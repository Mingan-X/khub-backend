"""V5 图构建：内存抽取准备与 Neo4j 原子写入分离，关系保留文档/块证据。"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timezone

from neo4j import unit_of_work
from pydantic import BaseModel, ConfigDict, model_validator

from app.core.config import Settings
from app.pipeline.chunking import ChunkingService
from app.pipeline.extraction import ExtractionService
from app.pipeline.kg_schema import ExtractionResult
from app.pipeline.search_document import validate_document_id
from app.pipeline.types import DocumentChunk, PipelineDocument


logger = logging.getLogger(__name__)


class GraphBuildError(RuntimeError):
    """连接、事务或图契约故障；必须传播到消费者，不能静默跳过。"""


class ExtractedChunk(BaseModel):
    """块和其抽取结果一起冻结，避免模型生成的 ID 决定写入归属。"""

    model_config = ConfigDict(frozen=True, extra="forbid")
    chunk: DocumentChunk
    extraction: ExtractionResult


class PreparedGraph(BaseModel):
    """整篇已经准备好的结果；所有契约检查在 Neo4j 首次写入前完成。"""

    model_config = ConfigDict(frozen=True, extra="forbid")
    document: PipelineDocument
    parts: tuple[ExtractedChunk, ...]

    @model_validator(mode="after")
    def validate_ownership(self):
        """确保本篇块序列与每块关系端点一致，拒绝跨文档或重复证据。"""
        ids = set()
        for index, part in enumerate(self.parts):
            chunk = part.chunk
            if (chunk.document_id != self.document.id or chunk.chunk_index != index
                    or chunk.total_chunks != len(self.parts) or chunk.chunk_id in ids):
                raise ValueError("图谱块归属、序号或数量不一致")
            ids.add(chunk.chunk_id)
            names = {entity.name for entity in part.extraction.entities}
            if len(names) != len(part.extraction.entities):
                raise ValueError("同块实体名称重复")
            keys = {(r.source, r.target, r.relation) for r in part.extraction.relations}
            if len(keys) != len(part.extraction.relations):
                raise ValueError("同块关系证据重复")
            if any(r.source not in names or r.target not in names for r in part.extraction.relations):
                raise ValueError("关系端点必须属于当前块抽取的实体")
        return self


@dataclass(frozen=True)
class GraphWriteResult:
    """写入量是块数/提及数/关系证据数，不等于全局唯一实体数。"""

    chunks: int
    entity_mentions: int
    relation_evidence: int


class GraphBuildService:
    """复用官方异步 Driver；每次操作独占 Session，写回调里只做幂等 Cypher。

    一个空间的图变更共用 KGWriteLock 节点锁，跨进程也遵循同一顺序。
    这是保守的业务协调，不是自制数据库锁或分布式锁服务；吞吐受限。
    事务提交响应丢失/取消可能无法确定结果，依靠未ACK重投再次全量替换。
    """

    def __init__(self, driver, config: Settings, chunking: ChunkingService,
                 extraction: ExtractionService) -> None:
        self.driver = driver
        self.config = config
        self.namespace = config.neo4j_namespace
        self.chunking = chunking
        self.extraction = extraction

    def _driver(self):
        """禁用/释放不是成功空操作；调用时明确失败。"""
        if self.driver is None:
            raise GraphBuildError("Neo4j 未启用或连接已释放")
        return self.driver

    async def _run(self, tx, statement: str, **parameters):
        """参数化 Cypher 并消费全部结果；服务器超时设置在整个托管事务上。"""
        result = await tx.run(statement, parameters)
        return await result.data()

    async def _operate(self, callback, *, write: bool = True):
        """托管事务整体预算；取消时按官方建议杀掉 Session 的在途连接。"""
        session = self._driver().session(database=self.config.neo4j_database)
        primary_failed = False
        try:
            async with asyncio.timeout(self.config.neo4j_operation_timeout_seconds):
                operation = session.execute_write if write else session.execute_read
                return await operation(unit_of_work(timeout=self.config.neo4j_request_timeout_seconds)(callback))
        except asyncio.CancelledError:
            primary_failed = True
            session.cancel()
            raise
        except TimeoutError:
            primary_failed = True
            session.cancel()
            raise GraphBuildError("Neo4j 操作超过整体等待预算") from None
        except GraphBuildError:
            primary_failed = True
            raise
        except Exception as exc:
            primary_failed = True
            raise GraphBuildError(f"Neo4j 操作失败：{type(exc).__name__}") from None
        finally:
            try:
                await session.close()
            except asyncio.CancelledError:
                session.cancel()
                raise
            except Exception as exc:
                if primary_failed:
                    # 关闭故障不能把原取消改成业务失败，导致未完成消息误入死信。
                    logger.warning("Neo4j session close failed after primary error: error=%s", type(exc).__name__)
                else:
                    raise GraphBuildError(f"Neo4j Session 释放失败：{type(exc).__name__}") from None

    async def initialize(self) -> None:
        """创建唯一性约束并核对其结构；不修改其他空间的业务图。"""
        constraints = {"kh_v5_kg_document": ("KnowledgeDocument", ["namespace", "id"]),
                       "kh_v5_kg_chunk": ("DocumentChunk", ["namespace", "chunkId"]),
                       "kh_v5_kg_entity": ("KnowledgeEntity", ["namespace", "name"]),
                       "kh_v5_kg_lock": ("KGWriteLock", ["namespace"])}
        async def initialize_tx(tx):
            # 标签、属性和名字均为代码常量，业务输入全部使用参数。
            for name, (label, properties) in constraints.items():
                expression = ", ".join("n." + prop for prop in properties)
                await self._run(tx, f"CREATE CONSTRAINT {name} IF NOT EXISTS FOR (n:{label}) REQUIRE ({expression}) IS UNIQUE")
            actual = await self._run(tx, "SHOW CONSTRAINTS YIELD name, type, labelsOrTypes, properties RETURN *")
            by_name = {row["name"]: row for row in actual}
            for name, (label, properties) in constraints.items():
                row = by_name.get(name, {})
                if (row.get("type") != "UNIQUENESS" or row.get("labelsOrTypes") != [label]
                        or row.get("properties") != properties):
                    raise GraphBuildError("Neo4j 已有约束与 V5 图模型不匹配")
        await self._operate(initialize_tx)
        await self.check()

    async def check(self) -> dict:
        """真实读服务版本；禁用返回 disabled，运行时不可用明确失败。"""
        if not self.config.neo4j_enabled:
            return {"status": "disabled"}
        async def read(tx):
            return await self._run(tx, "CALL dbms.components() YIELD versions RETURN versions[0] AS version")
        rows = await self._operate(read, write=False)
        if not rows or not rows[0]["version"].startswith("5.26."):
            raise GraphBuildError("当前方案要求 Neo4j 5.26 LTS")
        return {"status": "ok", "version": rows[0]["version"], "namespace": self.namespace}

    async def prepare(self, document: PipelineDocument) -> PreparedGraph:
        """复用 RAG 分块；整篇串行抽取成功后返回冻结结果，不访问 Neo4j。"""
        if not isinstance(document, PipelineDocument):
            raise ValueError("图准备必须提供 PipelineDocument")
        chunks = self.chunking.chunk(document)
        parts = []
        async with asyncio.timeout(self.config.kg_total_timeout_seconds):
            for chunk in chunks:
                extracted = await self.extraction.extract(chunk.content, chunk.heading, document.title)
                parts.append(ExtractedChunk(chunk=chunk, extraction=extracted))
        return PreparedGraph(document=document, parts=tuple(parts))

    async def _lock(self, tx) -> None:
        """属性读后自增让 Neo4j 获取排他节点锁，事务结束时自动释放。"""
        await self._run(tx, "MERGE (l:KGWriteLock {namespace:$ns}) "
                        "SET l.revision=coalesce(l.revision,0)+1", ns=self.namespace)

    async def _clear(self, tx, document_id: str, *, drop_document: bool) -> list[str]:
        """空间锁内撤销本篇证据和块；返回曾被本篇提及的候选孤儿名称。"""
        rows = await self._run(tx,
            "MATCH (c:DocumentChunk {namespace:$ns,documentId:$id})-[:MENTIONS]->(e:KnowledgeEntity {namespace:$ns}) "
            "RETURN DISTINCT e.name AS name", ns=self.namespace, id=document_id)
        await self._run(tx, "MATCH ()-[r:RELATED_TO {namespace:$ns,documentId:$id}]->() DELETE r",
                        ns=self.namespace, id=document_id)
        await self._run(tx, "MATCH (c:DocumentChunk {namespace:$ns,documentId:$id}) DETACH DELETE c",
                        ns=self.namespace, id=document_id)
        if drop_document:
            await self._run(tx, "MATCH (d:KnowledgeDocument {namespace:$ns,id:$id}) DETACH DELETE d",
                            ns=self.namespace, id=document_id)
        return [row["name"] for row in rows]

    async def _remove_orphans(self, tx, candidates: list[str]) -> None:
        """仅清本篇候选；所有本空间写入持同一锁，避免与新提及创建竞争。"""
        await self._run(tx, "UNWIND $names AS name MATCH (e:KnowledgeEntity {namespace:$ns,name:name}) "
                        "WHERE NOT (e)<-[:MENTIONS]-(:DocumentChunk {namespace:$ns}) DETACH DELETE e",
                        ns=self.namespace, names=candidates)

    async def replace_document(self, prepared: PreparedGraph) -> GraphWriteResult:
        """一次事务替换本篇；异常回滚旧图，确认不确定时仍失败并允许幂等重投。"""
        if not isinstance(prepared, PreparedGraph):
            raise ValueError("图写入必须提供 PreparedGraph")
        # 防御 model_construct 或未校验的外部对象，在第一条写语句前完整复核。
        prepared = PreparedGraph.model_validate(prepared.model_dump())
        doc = prepared.document
        now = datetime.now(timezone.utc).isoformat()
        async def replace_tx(tx):
            await self._lock(tx)
            candidates = await self._clear(tx, doc.id, drop_document=False)
            await self._run(tx, "MERGE (d:KnowledgeDocument {namespace:$ns,id:$id}) "
                "ON CREATE SET d.createdAt=$now SET d.title=$title,d.summary=$summary,d.categoryId=$category,"
                "d.authorId=$author,d.teamId=$team,d.status=$status,d.isPublic=$public,d.updatedAt=$now,"
                "d.publishTime=$publish,d.extractionModel=$model,d.extractionMethod='json_mode'",
                ns=self.namespace, id=doc.id, now=now, title=doc.title, summary=doc.summary or "",
                category=doc.category_id, author=doc.author_id, team=doc.team_id, status=int(doc.status),
                public=doc.is_public, publish=doc.publish_time.isoformat() if doc.publish_time else None,
                model=self.config.kg_model)
            for part in prepared.parts:
                c = part.chunk
                await self._run(tx, "MERGE (c:DocumentChunk {namespace:$ns,chunkId:$chunk}) "
                    "SET c.documentId=$id,c.content=$content,c.heading=$heading,c.chunkIndex=$index,"
                    "c.totalChunks=$total,c.updatedAt=$now WITH c "
                    "MATCH (d:KnowledgeDocument {namespace:$ns,id:$id}) MERGE (d)-[r:HAS_CHUNK]->(c) SET r.chunkIndex=$index",
                    ns=self.namespace, id=doc.id, chunk=c.chunk_id, content=c.content, heading=c.heading,
                    index=c.chunk_index, total=c.total_chunks, now=now)
                await self._run(tx, "UNWIND $entities AS item MERGE (e:KnowledgeEntity {namespace:$ns,name:item.name}) "
                    "ON CREATE SET e.createdAt=$now WITH e,item MATCH (c:DocumentChunk {namespace:$ns,chunkId:$chunk}) "
                    "MERGE (c)-[m:MENTIONS]->(e) SET m.documentId=$id,m.entityType=item.type,"
                    "m.description=item.description,m.aliases=item.aliases,m.updatedAt=$now",
                    ns=self.namespace, id=doc.id, chunk=c.chunk_id, now=now,
                    entities=[e.model_dump(mode="json") for e in part.extraction.entities])
                await self._run(tx, "UNWIND $relations AS item "
                    "MATCH (a:KnowledgeEntity {namespace:$ns,name:item.source}),(b:KnowledgeEntity {namespace:$ns,name:item.target}) "
                    "MERGE (a)-[r:RELATED_TO {namespace:$ns,documentId:$id,chunkId:$chunk,relation:item.relation}]->(b) "
                    "ON CREATE SET r.createdAt=$now SET r.weight=item.weight,r.updatedAt=$now",
                    ns=self.namespace, id=doc.id, chunk=c.chunk_id, now=now,
                    relations=[r.model_dump(mode="json") for r in part.extraction.relations])
            await self._remove_orphans(tx, candidates)
            return GraphWriteResult(len(prepared.parts), sum(len(p.extraction.entities) for p in prepared.parts),
                                    sum(len(p.extraction.relations) for p in prepared.parts))
        return await self._operate(replace_tx)

    async def delete_document(self, document_id: str) -> None:
        """幂等删本篇全部图证据；PG 状态/锁由编排器负责，不在这里判断。"""
        document_id = validate_document_id(document_id)
        async def delete_tx(tx):
            await self._lock(tx)
            candidates = await self._clear(tx, document_id, drop_document=True)
            await self._remove_orphans(tx, candidates)
        await self._operate(delete_tx)

    async def inspect_document(self, document_id: str) -> dict:
        """内部验收读回，无查询 API；图源文不写入日志或健康响应。"""
        document_id = validate_document_id(document_id)
        async def read(tx):
            parameters = {"ns": self.namespace, "id": document_id}
            doc = await self._run(tx, "MATCH (d:KnowledgeDocument {namespace:$ns,id:$id}) RETURN properties(d) AS data", **parameters)
            chunks = await self._run(tx, "MATCH (c:DocumentChunk {namespace:$ns,documentId:$id}) "
                                    "RETURN properties(c) AS data ORDER BY c.chunkIndex", **parameters)
            mentions = await self._run(tx, "MATCH (c:DocumentChunk {namespace:$ns,documentId:$id})-[m:MENTIONS]->(e) "
                "RETURN c.chunkId AS chunk,e.name AS name,properties(m) AS data ORDER BY chunk,name", **parameters)
            relations = await self._run(tx, "MATCH (a)-[r:RELATED_TO {namespace:$ns,documentId:$id}]->(b) "
                "RETURN a.name AS source,b.name AS target,properties(r) AS data ORDER BY r.chunkId,source,target,r.relation", **parameters)
            return {"document": doc[0]["data"] if doc else None, "chunks": [r["data"] for r in chunks],
                    "mentions": mentions, "relations": relations}
        return await self._operate(read, write=False)
