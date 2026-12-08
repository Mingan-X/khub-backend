"""V18对话读图：按获准文档/同源块取实体关系，核验原文并保留可重查证据。

不修改图构建，不在图故障时伪造空匹配，也不把全局实体属性当当前用户的证据。
"""
import asyncio
import hashlib
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field
from app.pipeline.types import PipelineDocument
from app.services.query_scope import actor_fingerprint
from app.services.graph_query import SOURCE_MATCH, MENTION_MATCH
from app.services.rag_access import body_fingerprint
from app.schemas.ai import GraphSource

logger = logging.getLogger(__name__)
STOP_WORDS = {'流程', '要求', '办法', '如何', '怎么', '什么', '是什么'}
ENTITY_CAP, DOCUMENT_CAP, RELATION_CAP, PROOF_CAP = 8, 8, 40, 160
REVISION = 'MATCH (l:KGWriteLock {namespace:$ns}) RETURN l.revision AS revision'
MATCH_WORDS = """any(kw IN $keywords WHERE toLower(e.name)=kw
 OR toLower(replace(replace(e.name,'《',''),'》','')) STARTS WITH kw
 OR toLower(e.name) ENDS WITH kw
 OR any(a IN coalesce(m.aliases,[]) WHERE toLower(a)=kw OR toLower(a) STARTS WITH kw OR toLower(a) ENDS WITH kw))"""
ENTITIES = SOURCE_MATCH + MENTION_MATCH + 'WHERE ' + MATCH_WORDS + """
WITH e,min(CASE WHEN any(kw IN $keywords WHERE toLower(e.name)=kw) THEN 0
 WHEN any(kw IN $keywords WHERE toLower(e.name) STARTS WITH kw OR toLower(e.name) ENDS WITH kw) THEN 1 ELSE 2 END) AS rank
RETURN e.name AS name,rank ORDER BY rank,size(name),name LIMIT $entity_limit
"""
CHUNK_FIELDS = """document_id:d.id,chunk_id:c.chunkId,content:substring(c.content,0,20001),
 heading:c.heading,chunk_index:c.chunkIndex,total_chunks:c.totalChunks"""
MENTION_RETURN = 'RETURN {kind:"mention",' + CHUNK_FIELDS + """,name:e.name,
 entity_type:m.entityType,description:m.description,aliases:coalesce(m.aliases,[])} AS data"""
RELATION_MATCH = """
MATCH (d)-[:HAS_CHUNK]->(c:DocumentChunk {namespace:$ns,documentId:s.id})
MATCH (a:KnowledgeEntity {namespace:$ns})-[r:RELATED_TO {namespace:$ns,documentId:s.id}]->(b:KnowledgeEntity {namespace:$ns})
WHERE r.chunkId=c.chunkId
 AND EXISTS {(c)-[:MENTIONS {documentId:s.id}]->(a)}
 AND EXISTS {(c)-[:MENTIONS {documentId:s.id}]->(b)}
"""
RELATION_RETURN = 'RETURN {kind:"relation",' + CHUNK_FIELDS + """,source:a.name,target:b.name,
 relation:r.relation,weight:r.weight} AS data"""
MENTIONS = SOURCE_MATCH + MENTION_MATCH + 'WHERE e.name IN $names\n' + MENTION_RETURN + '\nLIMIT $limit'
RELATIONS = SOURCE_MATCH + RELATION_MATCH + 'AND a.name IN $names AND b.name IN $names\n' + RELATION_RETURN + '\nLIMIT $limit'
# 精确证据重查：每条指纹仅在自身namespace/文档/块/提及或关系下查找。
PROOF_MENTIONS = SOURCE_MATCH + 'UNWIND $proofs AS p\nWITH d,s,p WHERE p.kind="mention" AND p.document_id=s.id\n' + MENTION_MATCH + \
    'WHERE c.chunkId=p.chunk_id AND e.name=p.name\n' + MENTION_RETURN + '\nLIMIT $limit'
PROOF_RELATIONS = SOURCE_MATCH + 'UNWIND $proofs AS p\nWITH d,s,p WHERE p.kind="relation" AND p.document_id=s.id\n' + RELATION_MATCH + \
    'AND c.chunkId=p.chunk_id AND a.name=p.source AND b.name=p.target AND r.relation=p.relation\n' + RELATION_RETURN + '\nLIMIT $limit'


def graph_keywords(value):
    """有限实体词；拒绝整句/问号，不把无效项升级为宽泛全图搜索。"""
    if isinstance(value, str): value = [value]
    if not isinstance(value, list) or len(value) > 24: return []
    result, seen = [], set()
    for item in value:
        if not isinstance(item, str) or len(item) > 512: continue
        for word in re.split(r'[\s/]+', item):
            if not 2 <= len(word) <= 32 or word in STOP_WORDS or any(c in word for c in '？?。！!\x00'): continue
            if word.casefold() not in seen:
                seen.add(word.casefold()); result.append(word)
            if len(result) == 6: return result
    return result


class GraphRow(BaseModel):
    """查询只返回明确字段，不读取任意properties。"""
    model_config = ConfigDict(extra='forbid')
    kind: Literal['mention', 'relation']
    document_id: str = Field(pattern=r'^[1-9][0-9]{0,18}$')
    chunk_id: str = Field(pattern=r'^[0-9a-f]{64}$')
    content: str = Field(min_length=1, max_length=20000)
    heading: str | None = Field(default=None, max_length=2000)
    chunk_index: int = Field(ge=0, strict=True)
    total_chunks: int = Field(ge=1, strict=True)
    name: str = Field(default='', max_length=512)
    entity_type: str | None = Field(default=None, max_length=128)
    description: str | None = Field(default=None, max_length=1000)
    aliases: list[str] = Field(default_factory=list, max_length=8)
    source: str = Field(default='', max_length=512)
    target: str = Field(default='', max_length=512)
    relation: str = Field(default='', max_length=512)
    weight: float | None = Field(default=None, allow_inf_nan=False)


class GraphProof(BaseModel):
    """历史只保存查询定位与哈希，不复制图块正文；旧version1不需要此结构。"""
    model_config = ConfigDict(extra='forbid')
    namespace: str = Field(min_length=1, max_length=128)
    document_id: str = Field(pattern=r'^[1-9][0-9]{0,18}$')
    chunk_id: str = Field(pattern=r'^[0-9a-f]{64}$')
    kind: Literal['mention', 'relation']
    name: str = Field(default='', max_length=512)
    source: str = Field(default='', max_length=512)
    target: str = Field(default='', max_length=512)
    relation: str = Field(default='', max_length=512)
    digest: str = Field(pattern=r'^[0-9a-f]{64}$')


def proof_key(proof):
    return tuple(proof[name] for name in ('namespace', 'document_id', 'chunk_id', 'kind', 'name', 'source', 'target', 'relation'))


def row_proof(row, namespace):
    body = row.model_dump()
    body['aliases'] = sorted(set(body['aliases']))
    digest = hashlib.sha256(json.dumps(body, ensure_ascii=True, sort_keys=True).encode()).hexdigest()
    return GraphProof(namespace=namespace, digest=digest, **{k: body[k] for k in
        ('document_id', 'chunk_id', 'kind', 'name', 'source', 'target', 'relation')}).model_dump()


@dataclass
class GraphResult:
    """view给页面/模型，documents与proofs仅用于后端复核。"""
    view: dict
    sources: list = field(default_factory=list)
    documents: list = field(default_factory=list)
    proofs: list = field(default_factory=list)

    def evidence(self):
        return {'version': 2, 'documents': self.documents, 'graphs': self.proofs}


def empty_graph(keywords, status='empty', text='图谱中没有匹配实体'):
    return GraphResult({'query': ' / '.join(keywords), 'status': status, 'text': text, 'truncated': False,
        'entities': [], 'relations': [], 'documents': [], 'mentions': []})


class GraphChatService:
    """复用官方driver；每次读独占session，各Cypher在同一操作里顺序执行。"""
    def __init__(self, graph, access, config):
        self.graph, self.access, self.config = graph, access, config

    async def _read(self, sources, keywords=None, proofs=None):
        async def read(tx):
            params = {'ns': self.graph.namespace, 'sources': [s.fields for s in sources], 'limit': PROOF_CAP + 1}
            before = await self.graph._run(tx, REVISION, ns=self.graph.namespace)
            if proofs is None:
                candidates = await self.graph._run(tx, ENTITIES, **params,
                    keywords=[k.lower() for k in keywords], entity_limit=21)
                names = [r['name'] for r in candidates]
                mentions = await self.graph._run(tx, MENTIONS, **params, names=names)
                relations = await self.graph._run(tx, RELATIONS, **params, names=names)
            else:
                params['limit'] = 321
                candidates = []
                mentions = await self.graph._run(tx, PROOF_MENTIONS, **params, proofs=proofs)
                relations = await self.graph._run(tx, PROOF_RELATIONS, **params, proofs=proofs)
            after = await self.graph._run(tx, REVISION, ns=self.graph.namespace)
            return {'changed': before != after, 'candidates': candidates, 'rows': [r['data'] for r in mentions + relations]}
        return await self.graph._operate(read, write=False)

    async def validate_proofs(self, proofs, sources):
        """源正文由调用者校验；这里精确重查已使用的图内容，不依赖全图revision长期相等。"""
        if not proofs: return True
        if len(proofs) > 320: return False
        normalized = [GraphProof.model_validate(p).model_dump() for p in proofs]
        if any(p['namespace'] != self.graph.namespace or p['document_id'] not in sources for p in normalized): return False
        selected = [sources[i] for i in sorted({p['document_id'] for p in normalized})]
        async with asyncio.timeout(10):
            data = await self._read(selected, proofs=normalized)
        if data['changed'] or len(data['rows']) > 320: return False
        actual = {}
        for item in data['rows']:
            proof = row_proof(GraphRow.model_validate(item), self.graph.namespace)
            actual[proof_key(proof)] = proof['digest']
        return all(actual.get(proof_key(p)) == p['digest'] for p in normalized)

    async def _current(self, actor, reauthenticate):
        current = await reauthenticate()
        if actor_fingerprint(actor) != actor_fingerprint(current):
            raise HTTPException(409, '图谱查询期间授权发生变化')
        return {s.id: s for s in await self.access.scope.read(current)}

    async def retrieve(self, words, actor, reauthenticate):
        """一次图分支整体10秒，包含源文核验；取消直接传播，不吞成空图。"""
        try:
            async with asyncio.timeout(10):
                return await self._retrieve(words, actor, reauthenticate)
        except TimeoutError:
            await self._current(actor, reauthenticate)
            return empty_graph(graph_keywords(words), 'unavailable', '图谱查询超过等待预算，本轮未使用图结果')

    async def _retrieve(self, words, actor, reauthenticate):
        """初次网络故障安全降级；认证异常向上抛出，未核验行不能发给模型或页面。"""
        keywords = graph_keywords(words)
        before = await self._current(actor, reauthenticate)
        if not keywords: return empty_graph([], 'skipped', '没有有效图谱词，本轮未查询图谱')
        if not before: return empty_graph(keywords)
        try:
            async with asyncio.timeout(10):
                data = await self._read(list(before.values()), keywords)
                if data['changed']: return empty_graph(keywords, 'stale', '图谱查询期间发生变化，本轮未使用图结果')
                if len(data['rows']) > PROOF_CAP:
                    result = empty_graph(keywords, 'unavailable', '图谱候选超过验证预算，本轮未使用图结果')
                    result.view['truncated'] = True
                    return result
                rows = [GraphRow.model_validate(row) for row in data['rows']]
        except Exception as exc:
            logger.warning('Chat graph unavailable: error=%s', type(exc).__name__)
            # 再验证身份；不要让Neo4j故障掩盖同时发生的撤权。
            await self._current(actor, reauthenticate)
            return empty_graph(keywords, 'unavailable', '图谱暂不可用，本轮继续使用其他资料')
        current = await self._current(actor, reauthenticate)
        if any(current.get(r.document_id) != before.get(r.document_id) for r in rows):
            raise HTTPException(409, '图谱来源的发布范围已变化')
        # 当前源分块重建只使用本轮命中文档，正文不会进入额外抽取模型。
        documents, chunks = {}, {}
        for did in sorted({r.document_id for r in rows}):
            source = current.get(did)
            if source is None: continue
            body = await self.access.repository.get_by_content_id(source.content_id)
            fingerprint = body_fingerprint(body, did)
            if fingerprint is None: continue
            fields = source.fields
            doc = PipelineDocument(id=did, title=fields['title'], summary=fields['summary'], content=body['content'],
                status=fields['status'], is_public=fields['isPublic'], category_id=fields['categoryId'],
                author_id=fields['authorId'], team_id=fields['teamId'],
                publish_time=datetime.fromisoformat(fields['publishTime']) if fields['publishTime'] else None)
            chunks.update({c.chunk_id: c for c in self.access.chunking.chunk(doc)})
            documents[did] = {'id': did, 'key': source.key, 'version': fingerprint[0], 'digest': fingerprint[1]}
        valid = [r for r in rows if r.document_id in documents and (c := chunks.get(r.chunk_id)) is not None
                 and (r.content, r.heading, r.chunk_index, r.total_chunks) == (c.content, c.heading, c.chunk_index, c.total_chunks)]
        if not valid and rows: return empty_graph(keywords, 'stale', '图谱与当前正文不一致，本轮未使用图结果')
        names = {r.name for r in valid if r.kind == 'mention'}
        selected_names = [r['name'] for r in data['candidates'] if r['name'] in names][:ENTITY_CAP]
        selected_docs = sorted({r.document_id for r in valid if r.kind == 'mention' and r.name in selected_names})[:DOCUMENT_CAP]
        mentions = sorted([r for r in valid if r.kind == 'mention' and r.name in selected_names and r.document_id in selected_docs],
                          key=lambda r: (r.document_id, r.chunk_id, r.name))
        proofs_set = {(r.document_id, r.chunk_id, r.name) for r in mentions}
        relations = sorted([r for r in valid if r.kind == 'relation' and r.relation
            and all((r.document_id, r.chunk_id, name) in proofs_set for name in (r.source, r.target))],
            key=lambda r: (r.source, r.target, r.relation, r.document_id, r.chunk_id))[:RELATION_CAP]
        if not mentions: return empty_graph(keywords)
        used = mentions + relations
        representative = {}
        for row in mentions: representative.setdefault(row.name, row)
        sources = []
        for i, did in enumerate(selected_docs, 1):
            facts = [f'{r.source} → {r.target}（{r.relation}）' for r in relations if r.document_id == did]
            if not facts: facts = [r.name for r in mentions if r.document_id == did]
            sources.append(GraphSource(index=i, document_id=did, document_title=current[did].fields['title'],
                excerpt='图谱抽取：' + '；'.join(facts)[:400], chunk_ids=sorted({r.chunk_id for r in used if r.document_id == did})))
        indices = {s.document_id: s.index for s in sources}
        view = {'query': ' / '.join(keywords), 'status': 'ok', 'text': '已检索经来源核验的实体关系',
            'truncated': len(data['candidates']) > ENTITY_CAP or len(names) > len(representative) or len(valid) > len(used),
            'entities': [{'name': name, 'type': row.entity_type, 'description': row.description,
                          'citation': 'G' + str(indices[row.document_id])} for name, row in representative.items()],
            'relations': [{'source': r.source, 'target': r.target, 'relation': r.relation,
                'documentId': r.document_id, 'chunkId': r.chunk_id, 'citation': 'G'+str(indices[r.document_id])} for r in relations],
            'documents': [{'documentId': s.document_id, 'title': s.document_title} for s in sources],
            'mentions': [{'documentId': r.document_id, 'entity': r.name, 'chunkId': r.chunk_id} for r in mentions]}
        result = GraphResult(view, sources, [documents[i] for i in selected_docs],
                             [row_proof(r, self.graph.namespace) for r in used])
        await self.check(result.evidence(), actor, reauthenticate)
        return result

    async def check(self, evidence, actor, reauthenticate, *, verify_graph=True):
        """一旦图结果被本轮使用，故障或变更必须终止，而不是降级掩盖旧图输入。"""
        current = await self._current(actor, reauthenticate)
        for row in evidence['documents']:
            source = current.get(row['id'])
            if source is None or source.key != row['key']:
                raise HTTPException(409, '图谱来源权限或发布状态已变化')
            body = await self.access.repository.get_by_content_id(source.content_id)
            if body_fingerprint(body, row['id']) != (row['version'], row['digest']):
                raise HTTPException(409, '图谱来源正文已变化')
        if not verify_graph or not evidence.get('graphs'): return
        try:
            valid = await self.validate_proofs(evidence['graphs'], current)
        except Exception:
            raise HTTPException(503, '无法复核本轮已使用的图谱来源') from None
        if not valid: raise HTTPException(409, '本轮图谱抽取结果已变化，请重新提问')
