"""V3 编排、输入版本保护、消费者确认和关闭边界的正式测试。"""

import asyncio
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.mq.document_pipeline import DocumentPipelineConsumer
from app.mq.messages import ReindexMessage
from app.mq.rabbitmq import RabbitMQ
from app.pipeline.chunking import ChunkingService
from app.pipeline.orchestrator import PipelineError, PipelineOrchestrator
from app.pipeline.types import DocumentChunk
from app.pipeline.vector_index import VectorIndexError


def settings():
    """不读本机凭据；测试不连接任何外部服务。"""
    return Settings(_env_file=None, mongo_uri="mongodb://localhost")


def message():
    """实际 JSON 消息合同；仅 ACK/reject 是协作者替身。"""
    return SimpleNamespace(
        body=ReindexMessage(document_ids=["123"]).model_dump_json(by_alias=True).encode(),
        ack=AsyncMock(), reject=AsyncMock(),
    )


class OrchestratorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        """保留实际分块/模型；只替换数据库、模型远程调用和ES边界。"""
        self.doc = Document(id=123, title="Policy", content_id="507f1f77bcf86cd799439011",
                            deleted=False, status=DocumentStatus.Published, is_public=True,
                            publish_time=datetime(2026, 11, 18, 10))
        self.body = {"documentId": "123", "content": "# Policy\n\nClose unused accounts.", "version": 1}
        self.repository = SimpleNamespace(get_by_content_id=AsyncMock(side_effect=lambda _: self.body))
        self.in_transaction = False
        self.db = MagicMock(spec=AsyncSession)
        self.result = MagicMock()
        self.result.one_or_none.side_effect = lambda: self.doc
        self.db.scalars = AsyncMock(return_value=self.result)
        self.db.begin.return_value.__aenter__.side_effect = self._enter_transaction
        self.db.begin.return_value.__aexit__.side_effect = self._leave_transaction
        context = MagicMock()
        context.__aenter__.return_value = self.db
        self.sessions = MagicMock(return_value=context)
        self.embedding = SimpleNamespace(embed_chunks=AsyncMock(side_effect=self._embed))
        self.index = SimpleNamespace(replace_document_chunks=AsyncMock(return_value=1),
                                     delete_by_doc_id=AsyncMock(return_value=0))
        self.pipeline = PipelineOrchestrator(self.sessions, self.repository, ChunkingService(settings()),
                                             self.embedding, self.index)

    async def _enter_transaction(self):
        self.in_transaction = True

    async def _leave_transaction(self, *args):
        self.in_transaction = False
        return False

    async def _embed(self, chunks):
        """模型阶段没有数据库事务；返回新的冻结块，不改源块。"""
        self.assertFalse(self.in_transaction)
        return [DocumentChunk.model_validate({**c.model_dump(), "embedding": (1.0,) + (0.0,) * 1023})
                for c in chunks]

    async def test_real_chunking_and_snapshot_flow(self):
        """完整路径在模型后重新读取并取PG行锁，再写新块。"""
        await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.assertEqual(self.sessions.call_count, 2)
        self.assertEqual(self.repository.get_by_content_id.await_count, 2)
        first, second = [call.args[0] for call in self.db.scalars.await_args_list]
        self.assertNotIn("FOR UPDATE", str(first))
        self.assertIn("FOR UPDATE", str(second))
        doc_id, blocks = self.index.replace_document_chunks.await_args.args
        self.assertEqual(doc_id, "123")
        self.assertEqual(len(blocks[0].embedding), 1024)
        self.assertTrue(blocks[0].is_public)
        self.assertEqual(blocks[0].publish_time, datetime(2026, 11, 18, 2, tzinfo=timezone.utc))
        self.index.delete_by_doc_id.assert_not_awaited()

    async def test_inactive_or_missing_document_removes_stale_chunks_without_model(self):
        """失效旧消息不能将草稿/归档/删除文档重新索引。"""
        for state in (None, DocumentStatus.Draft, DocumentStatus.Archived, "deleted"):
            original = self.doc
            if state is None:
                self.doc = None
            elif state == "deleted":
                self.doc.deleted = True
            else:
                self.doc.status = state
            await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
            self.doc = original
            self.doc.deleted = False
            self.doc.status = DocumentStatus.Published
        self.embedding.embed_chunks.assert_not_awaited()
        self.assertEqual(self.index.delete_by_doc_id.await_count, 4)
        self.index.replace_document_chunks.assert_not_awaited()

    async def test_missing_or_corrupt_body_is_failure_without_index_cleanup(self):
        """读取失败保留既有索引，不能把故障当空文档。"""
        values = [None, {**self.body, "documentId": "456"}, {**self.body, "content": None},
                  {**self.body, "version": None}, {**self.body, "version": True}]
        for value in values:
            self.body = value
            with self.assertLogs("app.pipeline.orchestrator", level="ERROR"):
                with self.assertRaises(PipelineError):
                    await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.embedding.embed_chunks.assert_not_awaited()
        self.index.replace_document_chunks.assert_not_awaited()
        self.index.delete_by_doc_id.assert_not_awaited()

    async def test_model_failure_keeps_old_index_and_is_sanitized(self):
        """模型失败不先删旧块，不泄露供应商异常文本。"""
        self.embedding.embed_chunks.side_effect = RuntimeError("secret-key-and-body")
        with self.assertLogs("app.pipeline.orchestrator", level="ERROR"):
            with self.assertRaises(PipelineError) as caught:
                await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.assertNotIn("secret-key", str(caught.exception))
        self.index.delete_by_doc_id.assert_not_awaited()
        self.index.replace_document_chunks.assert_not_awaited()

    async def test_changed_body_version_prevents_stale_write(self):
        """即便正文相同，版本变化也不能确认旧准备任务完成。"""
        async def changed(chunks):
            result = await self._embed(chunks)
            self.body["version"] = 2
            return result
        self.embedding.embed_chunks.side_effect = changed
        with self.assertLogs("app.pipeline.orchestrator", level="ERROR"):
            with self.assertRaises(PipelineError):
                await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.index.replace_document_chunks.assert_not_awaited()
        self.index.delete_by_doc_id.assert_not_awaited()

    async def test_changed_metadata_prevents_stale_write(self):
        """作者/团队/标题/公开范围属于索引输入，不能用旧元数据覆盖。"""
        async def changed(chunks):
            result = await self._embed(chunks)
            self.doc.is_public = False
            return result
        self.embedding.embed_chunks.side_effect = changed
        with self.assertLogs("app.pipeline.orchestrator", level="ERROR"):
            with self.assertRaises(PipelineError):
                await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.index.replace_document_chunks.assert_not_awaited()

    async def test_archived_during_model_work_is_removed(self):
        """最新业务状态优先，取消过时写入并清理索引。"""
        async def changed(chunks):
            result = await self._embed(chunks)
            self.doc.status = DocumentStatus.Archived
            return result
        self.embedding.embed_chunks.side_effect = changed
        await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.index.delete_by_doc_id.assert_awaited_once_with("123")
        self.index.replace_document_chunks.assert_not_awaited()

    async def test_empty_source_removes_chunks_without_model(self):
        """当前空正文没有可检索块，清理旧索引而不请求模型。"""
        self.body["content"] = "   "
        await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.embedding.embed_chunks.assert_not_awaited()
        self.index.replace_document_chunks.assert_awaited_once_with("123", [])

    async def test_index_failure_reaches_actual_mq_dead_letter_boundary(self):
        """ES失败穿过真实编排/消费者后拒绝，绝不成功ACK。"""
        self.index.replace_document_chunks.side_effect = VectorIndexError("failed")
        mq = RabbitMQ(settings())
        consumer = DocumentPipelineConsumer(mq, self.pipeline)
        incoming = message()
        with self.assertLogs(level="ERROR"):
            await mq._handle_message(incoming, consumer._handle)
        incoming.ack.assert_not_awaited()
        incoming.reject.assert_awaited_once_with(requeue=False)
        self.assertEqual((consumer.completed, consumer.failed), (0, 1))

    async def test_ack_after_full_pipeline_returns(self):
        """确认发生在模型、ES写入和旧块清理全部完成之后。"""
        incoming = message()
        async def write(doc_id, chunks):
            self.assertTrue(self.in_transaction)
            incoming.ack.assert_not_awaited()
            return len(chunks)
        self.index.replace_document_chunks.side_effect = write
        mq = RabbitMQ(settings())
        consumer = DocumentPipelineConsumer(mq, self.pipeline)
        await mq._handle_message(incoming, consumer._handle)
        incoming.ack.assert_awaited_once()
        incoming.reject.assert_not_awaited()
        self.assertEqual(consumer.completed, 1)

    async def test_cancellation_is_not_transformed_to_business_failure(self):
        """关机取消不走错误ACK/拒绝路径，交给通道关闭后重投。"""
        self.embedding.embed_chunks.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        self.index.replace_document_chunks.assert_not_awaited()


class ConsumerTests(unittest.IsolatedAsyncioTestCase):
    async def test_start_is_idempotent_and_stop_cancels_subscription(self):
        """生命周期只注册一次，关闭不删除队列。"""
        mq = SimpleNamespace(consume=AsyncMock(return_value="tag"), cancel_consumer=AsyncMock())
        consumer = DocumentPipelineConsumer(mq, SimpleNamespace(handle_task=AsyncMock()))
        await consumer.start()
        await consumer.start()
        mq.consume.assert_awaited_once()
        await consumer.stop()
        mq.cancel_consumer.assert_awaited_once_with("tag")
        self.assertIsNone(consumer.tag)

    async def test_stop_leaves_inflight_message_unacknowledged(self):
        """关闭时取消在途模型调用，真实MQ边界保留未确认语义。"""
        mq = RabbitMQ(settings())
        mq.queue = SimpleNamespace(consume=AsyncMock(return_value="tag"), cancel=AsyncMock())
        entered, release = asyncio.Event(), asyncio.Event()
        async def handle(task):
            entered.set()
            await release.wait()
        consumer = DocumentPipelineConsumer(mq, SimpleNamespace(handle_task=handle))
        await consumer.start()
        incoming = message()
        running = asyncio.create_task(mq._handle_message(incoming, consumer._handle))
        await entered.wait()
        self.assertEqual(len(consumer.active), 1)
        await consumer.stop()
        self.assertTrue(running.cancelled())
        incoming.ack.assert_not_awaited()
        incoming.reject.assert_not_awaited()
        self.assertFalse(consumer.active)


if __name__ == "__main__":
    unittest.main()
