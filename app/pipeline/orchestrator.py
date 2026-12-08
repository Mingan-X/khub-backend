"""文档索引加工管线：读取文档 → 分块 → Embedding → ES。"""

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.mq.messages import KgBuildMessage, ReindexMessage, SearchIndexMessage
from app.pipeline.chunking import ChunkingService
from app.pipeline.embedding import EmbeddingService
from app.pipeline.types import PipelineDocument
from app.pipeline.vector_index import VectorIndexService
from app.pipeline.search_index import SearchIndexService
from app.pipeline.fulltext_document import build_fulltext_document
from app.repositories.document_content import DocumentContentRepository
from app.pipeline.graph_build import GraphBuildService


logger = logging.getLogger(__name__)
DATABASE_TIMEZONE = ZoneInfo("Asia/Shanghai")


class PipelineError(RuntimeError):
    """管线未完成；必须传播到消费者，不能成功 ACK。"""


class DocumentChangedDuringIndexing(PipelineError):
    """准备向量期间文档发生变化，需要重新发布当前版本。"""


@dataclass(frozen=True)
class DocumentSnapshot:
    """脱离 ORM 会话的输入快照；版本仅用于本次并发校验。"""

    document: PipelineDocument
    content_id: str
    body_version: int
    updated_at: datetime | None = None


class PipelineOrchestrator:
    """组合已有组件；不管理客户端连接，不直接发送或确认 MQ。

    外部模型调用前释放 PG 会话；向量准备好后锁住 PG 文档行，
    再次核对正文/元数据，写入及旧块清理完成后才返回。
    PG 行锁串行化遵循同一行锁的文档更新和索引写入；
    不提供 PG/Mongo/ES 跨库事务或原子索引版本切换。
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        repository: DocumentContentRepository,
        chunking: ChunkingService,
        embedding: EmbeddingService,
        vector_index: VectorIndexService,
        search_index: SearchIndexService | None = None,
        graph_build: GraphBuildService | None = None,
    ) -> None:
        """依赖来自应用 lifespan；每次读取使用独立 PG 会话。"""
        self.sessions = session_factory
        self.repository = repository
        self.chunking = chunking
        self.embedding = embedding
        self.vector_index = vector_index
        self.search_index = search_index
        self.graph_build = graph_build

    @staticmethod
    def _publish_time(value: datetime | None) -> datetime | None:
        """PG 无时区列按项目既有上海会话约定解释，输出 UTC。

        不改数据库时间；避免把本地 10 点直接写成 UTC 10 点。
        """
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=DATABASE_TIMEZONE)
        return value.astimezone(timezone.utc)

    async def _snapshot(
        self, db: AsyncSession, document_id: str, *, lock: bool = False,
    ) -> DocumentSnapshot | None:
        """读取 PG 和 Mongo 源正文；不存在/非发布返回 None。

        Mongo 缺失或关联损坏属于故障，不解释为空文档。
        第二次调用使用 PG 行锁，防止正常 PATCH/发布同时改写输入。
        """
        statement = select(Document).where(Document.id == int(document_id))
        if lock:
            statement = statement.with_for_update()
        doc = (await db.scalars(statement)).one_or_none()
        if doc is None or doc.deleted or doc.status != DocumentStatus.Published:
            return None
        body = await self.repository.get_by_content_id(doc.content_id)
        if body is None or body.get("documentId") != document_id:
            raise PipelineError("文档正文缺失或跨库关联不一致")
        content, version = body.get("content"), body.get("version")
        if not isinstance(content, str):
            raise PipelineError("源正文字段不是字符串")
        if not isinstance(version, int) or isinstance(version, bool) or version < 1:
            raise PipelineError("源正文缺少有效版本号")
        document = PipelineDocument(
            id=document_id, title=doc.title, content=content, summary=doc.summary, status=doc.status,
            is_public=doc.is_public,
            category_id=None if doc.category_id is None else str(doc.category_id),
            author_id=None if doc.author_id is None else str(doc.author_id),
            team_id=None if doc.team_id is None else str(doc.team_id),
            publish_time=self._publish_time(doc.publish_time),
        )
        return DocumentSnapshot(document, doc.content_id, int(version), doc.updated_at)

    async def _reindex(self, document_id: str) -> tuple[str, int]:
        """单篇准备、再次校验、保存；返回处理方式与写入块数。"""
        # 阶段1：读当前源文后释放连接，不在模型请求期间持有行锁。
        async with self.sessions() as db:
            async with db.begin():
                prepared = await self._snapshot(db, document_id)

        # 阶段2：使用既有 LangChain 分块与向量化封装，先准备结果。
        chunks = [] if prepared is None else self.chunking.chunk(prepared.document)
        vectors = await self.embedding.embed_chunks(chunks) if chunks else []

        # 阶段3：锁住元数据行，再读正文。正常编辑也先取这把行锁。
        async with self.sessions() as db:
            async with db.begin():
                current = await self._snapshot(db, document_id, lock=True)
                if current is None:
                    # 发布后又被归档/删除的旧任务，不能重新写回索引。
                    await self.vector_index.delete_by_doc_id(document_id)
                    return "removed", 0
                if current != prepared:
                    raise DocumentChangedDuringIndexing("文档在向量准备期间改变，请重新发布")
                # 阶段4：新块确认写完才清理多余旧块；失败不能假完成。
                count = await self.vector_index.replace_document_chunks(document_id, vectors)
                return "indexed", count

    async def handle_task(self, task: ReindexMessage) -> None:
        """处理索引重建与删除消息；全部文档成功才允许消费者 ACK。

        坏输入由 ReindexMessage 校验。单消息多文档仍不是跨文档事务，
        某篇失败时前面的写入可能已完成；稳定 ID 支持安全重复覆盖。
        """
        for document_id in task.document_ids:
            try:
                if task.type == "DELETE_BY_DOC_IDS":
                    async with self.sessions() as db:
                        async with db.begin():
                            doc = (await db.scalars(select(Document).where(
                                Document.id == int(document_id)).with_for_update())).one_or_none()
                            # 没有恢复接口；防御迟到 DELETE 删除仍有效的新发布索引。
                            if doc is not None and not doc.deleted and doc.status == DocumentStatus.Published:
                                action, count = "ignored-active-delete", 0
                            else:
                                count = await self.vector_index.delete_by_doc_id(document_id)
                                action = "removed"
                else:
                    action, count = await self._reindex(document_id)
            except Exception as exc:
                logger.error(
                    "RAG task failed: task_id=%s document_id=%s error=%s",
                    task.task_id, document_id, type(exc).__name__,
                )
                # 不带 SDK 原始响应、正文或模型认证信息。
                raise PipelineError(f"RAG 管线未完成：{type(exc).__name__}") from None
            logger.info(
                "RAG document finished: task_id=%s document_id=%s action=%s chunks=%s",
                task.task_id, document_id, action, count,
            )

    async def handle_search_task(self, task: SearchIndexMessage) -> None:
        """只信当前PG/Mongo全文；旧快照兼容输入，不作为索引源。"""
        try:
            if self.search_index is None:
                raise PipelineError("Search 索引服务未配置")
            prepared = None
            if task.type == "INDEX":
                async with self.sessions() as db:
                    prepared = await self._fulltext_snapshot(db, task.document_id)
            async with self.sessions() as db:
                async with db.begin():
                    current = await self._fulltext_snapshot(db, task.document_id, lock=True,
                                                            read_body=task.type != "DELETE")
                    if current is None:
                        await self.search_index.delete_document(task.document_id)
                        action = "removed"
                    elif task.type == "DELETE":
                        action = "ignored-active-delete"
                    else:
                        if current != prepared:
                            raise DocumentChangedDuringIndexing("读取全文期间来源发生变化，请重投当前任务")
                        await self.search_index.index_document(current[0])
                        action = "indexed"
        except Exception as exc:
            logger.error("Search task failed: task_id=%s document_id=%s error=%s",
                         task.task_id, task.document_id, type(exc).__name__)
            raise PipelineError(f"Search 管线未完成：{type(exc).__name__}") from None
        logger.info("Search document finished: task_id=%s document_id=%s action=%s",
                    task.task_id, task.document_id, action)

    async def _fulltext_snapshot(self, db, document_id, *, lock=False, read_body=True):
        """读完整源文并核对归属/版本；第二次读在文档写锁内进行。"""
        statement = select(Document).where(Document.id == int(document_id))
        if lock:
            statement = statement.with_for_update()
        doc = (await db.scalars(statement)).one_or_none()
        if doc is None or doc.deleted or doc.status != DocumentStatus.Published:
            return None
        if not read_body:
            return True
        body = await self.repository.get_by_content_id(doc.content_id)
        if (body is None or body.get("documentId") != document_id or body.get("deleted")
                or not isinstance(body.get("content"), str)
                or not isinstance(body.get("version"), int) or isinstance(body.get("version"), bool)
                or body["version"] < 1):
            raise PipelineError("发布全文归属或正文版本无效")
        return build_fulltext_document(doc, body["content"], body["version"]), doc.content_id

    async def _build_graph(self, document_id: str) -> str:
        """源快照→释放PG→整篇抽取→PG行锁复核→单个Neo4j事务替换。"""
        async with self.sessions() as db:
            async with db.begin():
                prepared = await self._snapshot(db, document_id)
        graph = None if prepared is None else await self.graph_build.prepare(prepared.document)
        async with self.sessions() as db:
            async with db.begin():
                current = await self._snapshot(db, document_id, lock=True)
                if current is None:
                    await self.graph_build.delete_document(document_id)
                    return "removed"
                if current != prepared:
                    raise DocumentChangedDuringIndexing("文档在 KG 抽取期间改变，请重新发布")
                await self.graph_build.replace_document(graph)
                return "built"

    async def _all_kg_ids(self):
        """BUILD_ALL 以开始时最大ID为上界分页，不把全部正文载入内存。

        未注册全量触发 API。真实验收仅在限定合成集合的读取替身中覆盖此分支。
        """
        async with self.sessions() as db:
            ceiling = (await db.execute(select(func.max(Document.id)).where(
                Document.deleted.is_(False), Document.status == DocumentStatus.Published))).scalar_one()
        if ceiling is None:
            return
        last = 0
        while last < ceiling:
            async with self.sessions() as db:
                ids = list((await db.scalars(select(Document.id).where(
                    Document.id > last, Document.id <= ceiling, Document.deleted.is_(False),
                    Document.status == DocumentStatus.Published).order_by(Document.id).limit(100))).all())
            if not ids:
                break
            for value in ids:
                yield str(value)
            last = ids[-1]

    async def handle_kg_task(self, task: KgBuildMessage) -> None:
        """KG 单篇成功才继续，整条消息成功才 ACK；多文档不是跨文档事务。"""
        if self.graph_build is None:
            raise PipelineError("KG 图服务未配置")
        async def handle(document_id):
            if task.type == "DELETE_BY_DOC_IDS":
                async with self.sessions() as db:
                    async with db.begin():
                        doc = (await db.scalars(select(Document).where(
                            Document.id == int(document_id)).with_for_update())).one_or_none()
                        if doc is not None and not doc.deleted and doc.status == DocumentStatus.Published:
                            return "ignored-active-delete"
                        await self.graph_build.delete_document(document_id)
                        return "removed"
            return await self._build_graph(document_id)
        try:
            if task.type == "BUILD_ALL":
                async for document_id in self._all_kg_ids():
                    await handle(document_id)
            else:
                for document_id in task.document_ids:
                    await handle(document_id)
        except Exception as exc:
            logger.error("KG task failed: task_id=%s error=%s code=%s http_status=%s", task.task_id, type(exc).__name__,
                         getattr(exc, "code", "pipeline_failure"), getattr(exc, "http_status", None))
            raise PipelineError(f"KG 管线未完成：{type(exc).__name__}") from None
