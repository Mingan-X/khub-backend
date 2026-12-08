"""仅可见性更新：先提交PG授权，再按当前正文证据同步派生元数据，不调用模型。"""

from app.services.collaboration import pending_guard
from sqlalchemy.ext.asyncio import AsyncSession


import asyncio
import logging
from sqlalchemy import select, update
from app.models.collaboration import DocumentShare
from elasticsearch.helpers import async_scan
from fastapi import HTTPException
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.services.document_access import assert_writable, stamp_update
from app.services.team_access import validate_binding
from app.services.query_scope import source_key, publication_fields
from app.services.rag_access import body_fingerprint
from app.pipeline.fulltext_document import build_fulltext_document
from app.pipeline.types import PipelineDocument, DocumentChunk

logger = logging.getLogger(__name__)
VISIBILITY_FIELDS = {"is_public", "team_id"}


def same_except_visibility(actual, expected):
    """不能把旧正文/发布代赋予新权限；仅允许两个授权字段不同。"""
    ignore = {"is_public", "team_id", "embedding"}
    return actual.model_dump(exclude=ignore) == expected.model_dump(exclude=ignore)


class VisibilityService:
    """文档行锁协调原索引管线，ES版本CAS和图事务拒绝过期写入。

    PG授权先提交，三路同步并非分布式事务。失败返回unconfirmed；重提同一范围可修复，
    不能将已缺失或正文不同的派生记录伪装成同步成功。无自动重试收费调用。
    """

    def __init__(self, sessions, repository, chunking, vector, search, graph, config):
        self.sessions, self.repository, self.chunking = sessions, repository, chunking
        self.vector, self.search, self.graph, self.config = vector, search, graph, config

    async def change(self, document_id, payload, actor):
        changes = payload.model_dump(exclude_unset=True)
        if not changes or not set(changes).issubset(VISIBILITY_FIELDS):
            raise HTTPException(422, "可见范围请求只能包含公开和所属团队")
        if "team_id" in changes and changes["team_id"] is not None:
            changes["team_id"] = int(changes["team_id"])
        async with self.sessions() as db, db.begin():
            doc = (await db.scalars(select(Document).where(Document.id == document_id,
                Document.deleted.is_(False)).with_for_update())).one_or_none()
            if doc is None:
                raise HTTPException(404, "文档不存在")
            assert_writable(doc, actor)
            if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db,doc.id)
            if doc.status == DocumentStatus.PendingReview:
                raise HTTPException(400, "待审稿不能修改可见范围")
            if "team_id" in changes and changes["team_id"] != doc.team_id:
                await validate_binding(db, actor, changes["team_id"], lock=True)
            changed = any(getattr(doc,name)!=value for name,value in changes.items())
            if changed and isinstance(db, AsyncSession) and db.info.get("document_revisions") is True:
                await db.execute(update(DocumentShare).where(DocumentShare.document_id==document_id).values(revoked=True))
            for name, value in changes.items():
                setattr(doc, name, value)
            stamp_update(doc, actor)
            await db.flush(); await db.refresh(doc)
            expected_key = source_key(doc)
            published = doc.status == DocumentStatus.Published
        states = {name: "not-required" for name in ("search", "rag", "graph")}
        if published:
            states = await self.synchronize(document_id, expected_key)
        return doc, states

    async def synchronize(self, document_id, expected_key):
        """PG写已提交；重取行锁后只处理仍匹配的最新版本，等待上限30秒。"""
        states = {name: "unconfirmed" for name in ("search", "rag", "graph")}
        try:
            async with asyncio.timeout(30), self.sessions() as db, db.begin():
                doc = (await db.scalars(select(Document).where(Document.id == document_id).with_for_update())).one_or_none()
                if doc is None or doc.deleted or doc.status != DocumentStatus.Published or source_key(doc) != expected_key:
                    return states
                body = await self.repository.get_by_content_id(doc.content_id)
                evidence = body_fingerprint(body, str(doc.id))
                if evidence is None:
                    return states
                pipeline = PipelineDocument(id=str(doc.id), title=doc.title, content=body["content"], summary=doc.summary,
                    category_id=None if doc.category_id is None else str(doc.category_id),
                    team_id=None if doc.team_id is None else str(doc.team_id),
                    author_id=None if doc.author_id is None else str(doc.author_id), status=doc.status,
                    is_public=doc.is_public, publish_time=publication_fields(doc)["publishTime"])
                chunks = self.chunking.chunk(pipeline)
                fulltext = build_fulltext_document(doc, body["content"], evidence[0])
                for name, operation in (("search", lambda: self.sync_search(fulltext)),
                                        ("rag", lambda: self.sync_vector(chunks, str(doc.id))),
                                        ("graph", lambda: self.sync_graph(pipeline, chunks))):
                    try:
                        await operation()
                        states[name] = "synced"
                    except Exception as exc:
                        logger.warning("Visibility synchronization failed: target=%s error=%s", name, type(exc).__name__)
        except Exception as exc:
            logger.warning("Visibility synchronization incomplete: error=%s", type(exc).__name__)
        return states

    async def sync_search(self, expected):
        client = self.search._client()
        row = await client.get(index=self.search.index, id=expected.id)
        actual = self.search.document_type.model_validate({k:v for k,v in row["_source"].items() if k != "indexedAt"})
        # teamId只存在sourceKey里；其他元数据/正文/版本必须逐字段一致。
        ignore = {"source_key", "is_public", "updated_at", "view_count", "like_count", "comment_count"}
        if actual.model_dump(exclude=ignore) != expected.model_dump(exclude=ignore):
            raise ValueError("全文发布版本不一致")
        await client.update(index=self.search.index, id=expected.id, if_seq_no=row["_seq_no"],
            if_primary_term=row["_primary_term"], refresh=True,
            doc={"sourceKey":expected.source_key,"isPublic":expected.is_public,"updatedAt":expected.updated_at.isoformat()})

    async def sync_vector(self, chunks, document_id):
        client = self.vector._client()
        expected = {row.chunk_id: row for row in chunks}
        rows = []
        async for row in async_scan(client, index=self.vector.index,
                query={"query":{"term":{"document_id":document_id}}, "seq_no_primary_term":True},
                source_excludes=["embedding"]):
            rows.append(row)
            if len(rows)>10000:
                raise ValueError("向量块预算超限")
        if {row["_id"] for row in rows} != set(expected):
            raise ValueError("向量块集合不是当前正文")
        for row in rows:
            actual = DocumentChunk.model_validate({k:v for k,v in row["_source"].items() if k != "indexed_at"})
            if not same_except_visibility(actual, expected[row["_id"]]):
                raise ValueError("向量块发布版本不一致")
        operations=[]
        for row in rows:
            chunk=expected[row["_id"]]
            operations.extend([{"update":{"_index":self.vector.index,"_id":row["_id"],
                "if_seq_no":row["_seq_no"],"if_primary_term":row["_primary_term"]}},
                {"doc":{"is_public":chunk.is_public,"team_id":chunk.team_id}}])
        if operations:
            response=await client.bulk(operations=operations, refresh=True)
            if response.get("errors"):
                raise ValueError("向量元数据部分同步失败")

    async def sync_graph(self, document, chunks):
        graph=self.graph
        async def update(tx):
            await graph._lock(tx)
            parameters={"ns":graph.namespace,"id":document.id}
            docs=await graph._run(tx,"MATCH (d:KnowledgeDocument {namespace:$ns,id:$id}) RETURN properties(d) AS data",**parameters)
            rows=await graph._run(tx,"MATCH (c:DocumentChunk {namespace:$ns,documentId:$id}) RETURN properties(c) AS data",**parameters)
            if len(docs)!=1:
                raise ValueError("图文档不存在")
            data=docs[0]["data"]
            wanted={"title":document.title,"summary":document.summary or "","categoryId":document.category_id,
                "authorId":document.author_id,"status":int(document.status),"publishTime":document.publish_time.isoformat()}
            if any(data.get(key)!=value for key,value in wanted.items()):
                raise ValueError("图发布版本不一致")
            actual={row["data"]["chunkId"]:row["data"] for row in rows}
            if set(actual)!={row.chunk_id for row in chunks} or any(
                actual[c.chunk_id].get("content")!=c.content or actual[c.chunk_id].get("heading")!=c.heading
                or actual[c.chunk_id].get("chunkIndex")!=c.chunk_index or actual[c.chunk_id].get("totalChunks")!=c.total_chunks for c in chunks):
                raise ValueError("图块不是当前正文")
            await graph._run(tx,"MATCH (d:KnowledgeDocument {namespace:$ns,id:$id}) SET d.isPublic=$public,d.teamId=$team",
                **parameters,public=document.is_public,team=document.team_id)
        await graph._operate(update)
