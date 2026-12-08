"""V12全景：当前PG元数据与按源图证据组装，统计与画布都先授权。"""

import asyncio
import logging
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone

from fastapi import HTTPException
from app.schemas.graph_overview import GraphOverviewResponse
from app.services.graph_query import SOURCE_MATCH, MENTION_MATCH

logger = logging.getLogger(__name__)

DOCUMENTS = SOURCE_MATCH + "RETURN DISTINCT d.id AS id LIMIT $documentLimit"
MENTIONS = SOURCE_MATCH + MENTION_MATCH + """
RETURN DISTINCT d.id AS documentId,c.chunkId AS chunkId,e.name AS name,
                m.entityType AS type,m.description AS description
LIMIT $evidenceLimit
"""
RELATIONS = SOURCE_MATCH + """
MATCH (d)-[:HAS_CHUNK]->(c:DocumentChunk {namespace:$ns,documentId:s.id})
MATCH (a:KnowledgeEntity {namespace:$ns})-[r:RELATED_TO {namespace:$ns,documentId:s.id}]
      ->(b:KnowledgeEntity {namespace:$ns})
WHERE r.chunkId=c.chunkId
 AND EXISTS {(c)-[:MENTIONS {documentId:s.id}]->(a)}
 AND EXISTS {(c)-[:MENTIONS {documentId:s.id}]->(b)}
RETURN DISTINCT d.id AS documentId,c.chunkId AS chunkId,a.name AS source,
                b.name AS target,r.relation AS relation
LIMIT $evidenceLimit
"""
REVISION = "MATCH (l:KGWriteLock {namespace:$ns}) RETURN l.revision AS revision"


class GraphOverviewService:
    """共享既有Neo4j驱动；有界读取/组装，读接口不创建图节点或锁。"""

    def __init__(self, graph, config):
        self.graph, self.config = graph, config

    async def _read(self, sources):
        """前后读取同namespace写revision；托管读事务本身不冒称快照隔离。"""
        async def read(tx):
            parameters = {"ns": self.graph.namespace, "sources": [source.fields for source in sources],
                          "documentLimit": self.config.query_source_limit + 1,
                          "evidenceLimit": self.config.graph_overview_evidence_limit + 1}
            before = await self.graph._run(tx, REVISION, ns=self.graph.namespace)
            documents = await self.graph._run(tx, DOCUMENTS, **parameters)
            if len(documents) > self.config.query_source_limit:
                return {"overflow": True}
            mentions = await self.graph._run(tx, MENTIONS, **parameters)
            if len(mentions) > self.config.graph_overview_evidence_limit:
                return {"overflow": True}
            relations = await self.graph._run(tx, RELATIONS, **parameters)
            if len(relations) > self.config.graph_overview_evidence_limit:
                return {"overflow": True}
            after = await self.graph._run(tx, REVISION, ns=self.graph.namespace)
            return {"changed": before != after, "documents": documents, "mentions": mentions, "relations": relations}
        return await self.graph._operate(read, write=False)

    async def overview(self, request, sources):
        """图变化整次重读一次，再变409；基础设施/坏证据/预算故障503。"""
        try:
            async with asyncio.timeout(self.config.query_timeout_seconds):
                for _ in range(2):
                    data = await self._read(sources)
                    if data.get("overflow"):
                        raise HTTPException(503, "图谱来源证据超过当前查询预算")
                    if not data["changed"]:
                        return self.assemble(request, sources, data)
                raise HTTPException(409, "图谱在查询期间变化，请重新查询")
        except HTTPException:
            raise
        except Exception as exc:
            logger.warning("Graph overview failed: error=%s", type(exc).__name__)
            raise HTTPException(503, "图谱全景暂时不可用") from None

    def assemble(self, request, sources, data):
        """只组装已核验图来源；PG决定标签/原文时间，证据决定实体/关系。"""
        known = {source.id: source for source in sources}
        allowed = {row["id"]: known[row["id"]] for row in data["documents"]}
        # 代表说明的选择不依赖Neo4j返回顺序，也不会采用未选/私有文档属性。
        mentions = sorted(data["mentions"], key=lambda row: (row["documentId"], row["chunkId"], row["name"]))
        by_document = defaultdict(list);representatives = {};degrees = Counter();proofs = set()
        for row in mentions:
            if row["documentId"] not in allowed or not isinstance(row["name"], str) or not row["name"]:
                raise ValueError("不匹配的图提及证据")
            by_document[row["documentId"]].append(row)
            representatives.setdefault(row["name"], row)
            degrees[row["name"]] += 1
            proofs.add((row["documentId"], row["chunkId"], row["name"]))
        relations = data["relations"]
        for row in relations:
            if (not isinstance(row["relation"], str) or not row["relation"] or any(
                (row["documentId"], row["chunkId"], row[end]) not in proofs for end in ("source", "target"))):
                raise ValueError("不匹配的图关系证据")
        types = Counter((row["type"] or "CONCEPT") for row in representatives.values())
        type_counts = [{"type": kind, "count": count} for kind, count in sorted(types.items(), key=lambda item: (-item[1], item[0]))]
        # PG无时区时间已由QuerySource转UTC；缺失的历史时间稳定排到最后。
        minimum = datetime.min.replace(tzinfo=timezone.utc)
        ordered = sorted(allowed.values(), key=lambda source: source.id)
        ordered.sort(key=lambda source: source.updated_at or minimum, reverse=True)
        recent = [{"id": "doc:" + source.id, "name": source.fields["title"], "kind": "document",
                   "updatedAt": source.updated_at} for source in ordered[:8]]
        keyword = (request.keyword or "").casefold()

        def matches(source):
            timestamp = source.updated_at
            if request.from_ is not None and (timestamp is None or timestamp < request.from_):
                return False
            if request.to is not None and (timestamp is None or timestamp > request.to):
                return False
            text_fields = (source.fields["title"], source.fields["summary"], source.metadata["tags"])
            return (not keyword or any(keyword in (value or "").casefold() for value in text_fields)
                    or any(keyword in row["name"].casefold() or keyword in (row["description"] or "").casefold()
                           for row in by_document[source.id]))

        selected = [source for source in ordered if matches(source)][:request.doc_limit]
        selected_ids = {source.id for source in selected}
        nodes = {};edges = {};selected_proofs = set()

        def add_node(node):
            nodes.setdefault(node["id"], node)
            if len(nodes) > self.config.graph_overview_node_limit:
                raise HTTPException(503, "全景节点超过当前画布预算")

        def add_edge(source, target, relation, kind):
            edges.setdefault((kind, source, target, relation),
                {"source": source, "target": target, "relation": relation, "kind": kind})
            if len(edges) > self.config.graph_overview_edge_limit:
                raise HTTPException(503, "全景连线超过当前画布预算")

        for source in selected:
            document_id = "doc:" + source.id
            add_node({"id": document_id, "name": source.fields["title"], "kind": "document", "type": "DOCUMENT",
                      "documentId": source.id, "updatedAt": source.updated_at, "description": source.fields["summary"]})
            # 迭代拆标签，避免先为异常超大标签字符串分配整份列表。
            for match in re.finditer(r"[^,，]+", source.metadata["tags"] or ""):
                tag = match.group().strip()
                if tag:
                    add_node({"id": "tag:" + tag, "name": tag, "kind": "tag", "type": "TAG"})
                    add_edge(document_id, "tag:" + tag, "标注", "tagged")
        for row in mentions:
            if row["documentId"] not in selected_ids or request.entity_type and row["type"] != request.entity_type:
                continue
            entity_id = "entity:" + row["name"]
            add_node({"id": entity_id, "name": row["name"], "kind": "entity", "type": row["type"] or "CONCEPT",
                      "description": row["description"]})
            add_edge("doc:" + row["documentId"], entity_id, "提及", "mentions")
            selected_proofs.add((row["documentId"], row["chunkId"], row["name"]))
        visible_relations = set()
        for row in relations:
            if all((row["documentId"], row["chunkId"], row[end]) in selected_proofs for end in ("source", "target")):
                visible_relations.add((row["source"], row["target"], row["relation"]))
        for source, target, relation in sorted(visible_relations)[:400]:
            add_edge("entity:" + source, "entity:" + target, relation, "related")
        for edge in edges.values():
            if edge["source"] not in nodes or edge["target"] not in nodes:
                raise ValueError("画布存在悬空边")
        top = [{"name": name, "type": representatives[name]["type"], "degree": count}
               for name, count in sorted(degrees.items(), key=lambda item: (-item[1], item[0]))[:5]]
        return GraphOverviewResponse.model_validate({"nodes": [nodes[key] for key in sorted(nodes)],
            "edges": [edges[key] for key in sorted(edges)],
            "stats": {"nodeCount": len(nodes), "edgeCount": len(edges), "tagCount": sum(n["kind"] == "tag" for n in nodes.values()),
                "documentCount": len(allowed), "entityCount": len(representatives), "mentionCount": len(mentions),
                "relatedCount": len(relations), "entityTypes": type_counts},
            "topEntities": top, "recentNodes": recent, "entityTypes": [row["type"] for row in type_counts]})
