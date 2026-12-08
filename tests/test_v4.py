"""V4 双任务、过期/删除消息、错误确认和共享生命周期的正式测试。"""

import asyncio
import copy
import json
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from elastic_transport import ApiResponseMeta, NodeConfig
from elasticsearch import BadRequestError, NotFoundError
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

import test_document_publish as publishing
import test_pipeline as pipeline_tests
from app.core.elasticsearch import create_search_index_service
from app.models.document_status import DocumentStatus
from app.mq.document_pipeline import DocumentPipelineConsumer
from app.mq.document_pipeline_publisher import DocumentPipelinePublisher
from app.mq.messages import ReindexMessage, SearchIndexMessage
from app.mq.rabbitmq import RabbitMQ, RabbitMQError
from app.pipeline.orchestrator import PipelineError
from app.pipeline.search_document import SearchDocument, build_search_document, content_preview
from app.pipeline.search_index import SearchIndexError, SearchIndexService
from app.pipeline.fulltext_index import FullTextIndexService
from app.services.document import soft_delete_document


def config(**changes):
    """不读 .env、不连接服务、不调用模型。"""
    return pipeline_tests.Settings(_env_file=None, mongo_uri="mongodb://localhost", **changes)


def snapshot():
    """完整合同快照；固定 UTC 时间便于比较。"""
    return SearchDocument(id="123", title="Policy", summary=None, content="Close test accounts.",
                          category_id=None, tags="access,policy", status=1, is_public=False,
                          view_count=0, like_count=0, comment_count=0, author_id=None,
                          publish_time=datetime(2026, 11, 18, 2, tzinfo=timezone.utc),
                          created_at=datetime(2026, 11, 17, 2, tzinfo=timezone.utc),
                          updated_at=datetime(2026, 11, 18, 2, tzinfo=timezone.utc))


def search_task():
    return SearchIndexMessage(type="INDEX", document_id="123", document=snapshot())


def incoming(task):
    return SimpleNamespace(body=task.model_dump_json(by_alias=True).encode(), ack=AsyncMock(), reject=AsyncMock())


def not_found(body):
    """SDK 真实 404，区分缺记录和缺索引。"""
    return NotFoundError("failed", ApiResponseMeta(404, "1.1", {}, 0, NodeConfig("http", "localhost", 9200)), body)


class ContractTests(unittest.TestCase):
    def test_search_contract_has_snapshot_and_camel_case(self):
        task = search_task()
        data = json.loads(task.model_dump_json(by_alias=True))
        self.assertEqual(set(data), {"taskId", "type", "documentId", "document"})
        self.assertEqual(data["document"]["id"], "123")
        self.assertIn("publishTime", data["document"])
        self.assertNotIn("teamId", data["document"])
        self.assertEqual(SearchIndexMessage.model_validate(data), task)

    def test_missing_mismatched_delete_snapshot_and_unknown_type_are_invalid(self):
        SearchIndexMessage(type="INDEX", document_id="123")
        for data in ({"type": "INDEX", "document_id": "456", "document": snapshot()},
                     {"type": "DELETE", "document_id": "123", "document": snapshot()},
                     {"type": "OTHER", "document_id": "123"}):
            with self.subTest(data=data), self.assertRaises(ValidationError):
                SearchIndexMessage(**data)

    def test_bad_ids_dates_and_long_snapshot_are_rejected(self):
        for value in ("0", "01", "１", str(2**63), 123):
            with self.assertRaises(ValidationError):
                SearchIndexMessage(type="DELETE", document_id=value)
        for changes in ({"content": "a" * 1001}, {"publish_time": datetime(2026, 11, 18)},
                        {"status": 0}, {"view_count": -1}, {"is_public": "false"}):
            with self.assertRaises(ValidationError):
                SearchDocument.model_validate({**snapshot().model_dump(), **changes})

    def test_utf16_preview_never_persists_half_emoji(self):
        self.assertEqual(content_preview("中" * 1001), "中" * 1000)
        self.assertEqual(content_preview("a" * 998 + "😀" + "z"), "a" * 998 + "😀")
        self.assertEqual(content_preview("a" * 999 + "😀"), "a" * 999)
        self.assertIsNone(content_preview(""))

    def test_indices_cannot_share_a_name(self):
        with self.assertRaises(ValidationError):
            config(elasticsearch_document_index="kh_chunk")


class PublishTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.fixture = publishing.PublishTests()
        self.fixture.setUp()

    async def test_two_confirmed_tasks_have_distinct_ids_and_source_snapshot(self):
        f = self.fixture
        f.body["content"] = "a" * 1200
        data = (await f.request()).json()
        self.assertEqual((data["indexTaskStatus"], data["searchTaskStatus"]), ("queued", "queued"))
        rag, search = [call.args[0] for call in f.rabbitmq.publish.await_args_list[:2]]
        self.assertEqual(str(rag.task_id), data["indexTaskId"])
        self.assertEqual(str(search.task_id), data["searchTaskId"])
        self.assertNotEqual(rag.task_id, search.task_id)
        self.assertIsNone(search.document)
        self.assertEqual(f.body["content"], "a" * 1200)

    async def test_failure_of_either_route_does_not_cancel_other_or_rollback(self):
        for failed_type in ("INDEX", "BY_DOC_IDS"):
            self.setUp()
            f = self.fixture
            async def publish(task):
                self.assertTrue(f.committed)
                if task.type == failed_type:
                    raise RabbitMQError("not confirmed")
            f.rabbitmq.publish.side_effect = publish
            with self.assertLogs(level="WARNING"):
                data = (await f.request()).json()
            self.assertEqual(data["status"], 1)
            self.assertEqual(f.rabbitmq.publish.await_count, 3)
            self.assertEqual(data["searchTaskStatus"], "unconfirmed" if failed_type == "INDEX" else "queued")
            self.assertEqual(data["indexTaskStatus"], "unconfirmed" if failed_type == "BY_DOC_IDS" else "queued")

    async def test_search_uses_stable_asset_source_not_signed_response(self):
        f = self.fixture
        f.add_image()
        data = (await f.request()).json()
        search = f.rabbitmq.publish.await_args_list[1].args[0]
        self.assertIsNone(search.document)
        self.assertNotIn("storage.test", search.model_dump_json())
        self.assertIn("https://storage.test", data["content"])


class DeleteTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = MagicMock(spec=AsyncSession)
        self.db.execute.return_value = MagicMock()
        self.db.execute.return_value.one_or_none.return_value = (123, "507f1f77bcf86cd799439011")
        self.committed = False
        async def commit(*args):
            self.committed = True
        self.db.begin.return_value.__aexit__.side_effect = commit
        async def mark(content_id):
            self.assertTrue(self.committed)
            return True
        self.repo = SimpleNamespace(soft_delete=AsyncMock(side_effect=mark))
        async def send(task):
            self.assertTrue(self.committed)
        self.mq = SimpleNamespace(publish=AsyncMock(side_effect=send))

    async def remove(self):
        return await soft_delete_document(self.db, self.repo, 123, rabbitmq=self.mq)

    async def test_pg_commit_precedes_mongo_and_two_delete_tasks(self):
        self.assertEqual(await self.remove(), 123)
        rag, search = [call.args[0] for call in self.mq.publish.await_args_list[:2]]
        self.assertEqual((rag.type, rag.document_ids), ("DELETE_BY_DOC_IDS", ["123"]))
        self.assertEqual((search.type, search.document_id, search.document), ("DELETE", "123", None))

    async def test_mongo_failure_still_attempts_both_cleanup_tasks_and_propagates(self):
        self.repo.soft_delete.side_effect = RuntimeError("mongo failure")
        with self.assertLogs(level="ERROR"), self.assertRaises(RuntimeError):
            await self.remove()
        self.assertEqual(self.mq.publish.await_count, 3)

    async def test_cleanup_failure_does_not_undo_deleted_state(self):
        self.mq.publish.side_effect = RabbitMQError("unconfirmed")
        with self.assertLogs(level="WARNING"):
            self.assertEqual(await self.remove(), 123)
        self.assertTrue(self.committed)
        self.assertEqual(self.mq.publish.await_count, 3)

    async def test_missing_or_failed_pg_never_marks_body_or_sends(self):
        self.db.execute.return_value.one_or_none.return_value = None
        self.assertIsNone(await self.remove())
        self.repo.soft_delete.assert_not_awaited()
        self.mq.publish.assert_not_awaited()
        self.db.execute.side_effect = RuntimeError("sql failure")
        with self.assertRaises(RuntimeError):
            await self.remove()
        self.mq.publish.assert_not_awaited()


class SearchIndexTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = SimpleNamespace(info=AsyncMock(return_value={"version": {"number": "9.5.6"}}),
            indices=SimpleNamespace(exists=AsyncMock(return_value=False), create=AsyncMock(), get_mapping=AsyncMock()),
            index=AsyncMock(return_value={"result": "created", "_shards": {"failed": 0}}),
            get=AsyncMock(return_value={"_source": {"id": "123"}}),
            delete=AsyncMock(return_value={"result": "deleted", "_shards": {"failed": 0}}),
            cluster=SimpleNamespace(health=AsyncMock(return_value={"status": "green"})))
        self.service = SearchIndexService(self.client, config())
        self.client.indices.get_mapping.return_value = {self.service.index: {"mappings": self.service._mapping()}}

    async def test_create_and_existing_mapping_validation(self):
        await self.service.initialize()
        self.client.indices.create.assert_awaited_once()
        self.client.indices.exists.return_value = True
        for changes in ({"dynamic": "true"}, {"properties": {"id": {"type": "text"}}}, {"_meta": {}}):
            self.client.indices.get_mapping.return_value = {self.service.index: {"mappings": {**self.service._mapping(), **changes}}}
            with self.assertRaises(SearchIndexError):
                await self.service.initialize()
        self.assertEqual(self.client.indices.create.await_count, 1)

    async def test_concurrent_create_only_accepts_index_already_exists(self):
        for kind, allowed in (("resource_already_exists_exception", True), ("mapper_parsing_exception", False)):
            self.client.indices.create.side_effect = BadRequestError("failed", ApiResponseMeta(
                400, "1.1", {}, 0, NodeConfig("http", "localhost", 9200)), {"error": {"type": kind}})
            if allowed:
                await self.service.initialize()
            else:
                with self.assertRaises(SearchIndexError):
                    await self.service.initialize()

    async def test_upsert_uses_doc_id_and_keeps_snapshot_unchanged(self):
        doc = snapshot()
        before = doc.model_dump()
        self.assertEqual(await self.service.index_document(doc), "123")
        args = self.client.index.await_args.kwargs
        self.assertEqual(args["id"], "123")
        self.assertTrue(args["refresh"])
        self.assertIn("indexedAt", args["document"])
        self.assertNotIn("indexedAt", doc.model_dump())
        self.assertEqual(before, doc.model_dump())
        with self.assertRaises(ValueError):
            await self.service.index_document({"id": "123"})

    async def test_failed_or_partial_write_propagates_sanitized_error(self):
        self.client.index.side_effect = RuntimeError("secret response")
        with self.assertRaises(SearchIndexError) as caught:
            await self.service.index_document(snapshot())
        self.assertNotIn("secret", str(caught.exception))
        self.client.index.side_effect = None
        for result in ({"result": "noop"}, {"result": "created", "_shards": {"failed": 1}}):
            self.client.index.return_value = result
            with self.assertRaises(SearchIndexError):
                await self.service.index_document(snapshot())

    async def test_missing_document_is_idempotent_but_missing_index_is_failure(self):
        self.assertTrue(await self.service.delete_document("123"))
        self.client.delete.side_effect = not_found({"result": "not_found"})
        self.assertFalse(await self.service.delete_document("123"))
        self.client.get.side_effect = not_found({"found": False})
        self.assertIsNone(await self.service.get_document("123"))
        for body in ({"error": {"type": "index_not_found_exception"}}, {"status": 404}):
            for name in ("delete_document", "get_document"):
                getattr(self.client, "delete" if name == "delete_document" else "get").side_effect = not_found(body)
                with self.assertRaises(SearchIndexError):
                    await getattr(self.service, name)("123")

    async def test_delete_network_or_partial_error_is_failure(self):
        self.client.delete.side_effect = RuntimeError("private")
        with self.assertRaises(SearchIndexError):
            await self.service.delete_document("123")
        self.client.delete.side_effect = None
        self.client.delete.return_value = {"result": "deleted", "_shards": {"failed": 1}}
        with self.assertRaises(SearchIndexError):
            await self.service.delete_document("123")

    async def test_disabled_service_fails_operations_and_health_is_disabled(self):
        service = SearchIndexService(None, config(elasticsearch_enabled=False))
        self.assertEqual(await service.check(), {"status": "disabled"})
        for action, value in (("index_document", snapshot()), ("delete_document", "123"), ("get_document", "123")):
            with self.assertRaises(SearchIndexError):
                await getattr(service, action)(value)

    async def test_shared_client_is_released_on_exit_and_failed_init(self):
        vector = SimpleNamespace(client=self.client)
        self.client.indices.get_mapping.return_value = {self.service.index: {"mappings": FullTextIndexService._mapping()}}
        async with create_search_index_service(vector, config()) as service:
            self.assertIs(service.client, vector.client)
        self.assertIsNone(service.client)
        self.assertIs(vector.client, self.client)
        self.client.indices.get_mapping.side_effect = RuntimeError()
        with self.assertRaises(SearchIndexError):
            async with create_search_index_service(vector, config()):
                self.fail("不应启动")

    async def test_health_red_timeout_and_runtime_error_are_failures(self):
        for result in ({"status": "red"}, {"status": "green", "timed_out": True}):
            self.client.cluster.health.return_value = result
            with self.assertRaises(SearchIndexError):
                await self.service.check()
        self.client.cluster.health.side_effect = RuntimeError("private")
        with self.assertRaises(SearchIndexError):
            await self.service.check()


class PipelineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.fixture = pipeline_tests.OrchestratorTests()
        self.fixture.setUp()
        f = self.fixture
        f.doc.created_at = datetime(2026, 11, 17, 10)
        f.doc.updated_at = f.doc.publish_time
        f.doc.view_count = f.doc.like_count = f.doc.comment_count = 0
        self.task = SearchIndexMessage(type="INDEX", document_id="123", document=build_search_document(f.doc, f.body["content"]))
        self.index = SimpleNamespace(index_document=AsyncMock(), delete_document=AsyncMock())
        f.pipeline.search_index = self.index
        self.mq = RabbitMQ(config())
        self.consumer = DocumentPipelineConsumer(self.mq, f.pipeline)

    async def dispatch(self, task=None):
        item = incoming(task or self.task)
        await self.mq._handle_message(item, self.consumer._handle_search, model=SearchIndexMessage)
        return item

    async def test_index_rereads_current_fulltext_under_pg_lock_without_model(self):
        f = self.fixture
        async def index(doc):
            self.assertTrue(f.in_transaction)
        self.index.index_document.side_effect = index
        item = await self.dispatch()
        item.ack.assert_awaited_once()
        self.assertIn("FOR UPDATE", str(f.db.scalars.await_args.args[0]))
        self.assertEqual(f.repository.get_by_content_id.await_count, 2)
        f.embedding.embed_chunks.assert_not_awaited()

    async def test_outdated_snapshot_indexes_current_source_instead_of_old_body(self):
        for field in ("publish_time", "updated_at", "title", "is_public"):
            self.setUp()
            f = self.fixture
            old = getattr(f.doc, field)
            setattr(f.doc, field, old + timedelta(seconds=1) if isinstance(old, datetime) else (not old if isinstance(old, bool) else "New"))
            item = await self.dispatch()
            item.ack.assert_awaited_once()
            item.reject.assert_not_awaited()
            indexed = self.index.index_document.await_args.args[0]
            self.assertEqual(indexed.content, f.body["content"])
            self.assertEqual(indexed.title, f.doc.title)
            self.index.delete_document.assert_not_awaited()

    async def test_late_index_for_deleted_archived_or_missing_document_only_cleans(self):
        for state in ("deleted", "archived", "missing"):
            self.setUp()
            f = self.fixture
            if state == "missing":
                f.doc = None
            elif state == "deleted":
                f.doc.deleted = True
            else:
                f.doc.status = DocumentStatus.Archived
            item = await self.dispatch()
            item.ack.assert_awaited_once()
            self.index.index_document.assert_not_awaited()
            self.index.delete_document.assert_awaited_once_with("123")

    async def test_active_document_ignores_late_delete_in_both_pipelines(self):
        f = self.fixture
        await f.pipeline.handle_task(ReindexMessage(type="DELETE_BY_DOC_IDS", document_ids=["123"]))
        item = await self.dispatch(SearchIndexMessage(type="DELETE", document_id="123"))
        item.ack.assert_awaited_once()
        f.index.delete_by_doc_id.assert_not_awaited()
        self.index.delete_document.assert_not_awaited()

    async def test_rag_delete_is_locked_and_skips_embedding(self):
        f = self.fixture
        f.doc.deleted = True
        await f.pipeline.handle_task(ReindexMessage(type="DELETE_BY_DOC_IDS", document_ids=["123"]))
        f.index.delete_by_doc_id.assert_awaited_once_with("123")
        f.embedding.embed_chunks.assert_not_awaited()
        self.assertIn("FOR UPDATE", str(f.db.scalars.await_args.args[0]))

    async def test_search_write_and_delete_errors_reach_dead_letter_boundary(self):
        for delete in (False, True):
            self.setUp()
            if delete:
                self.fixture.doc.deleted = True
                self.index.delete_document.side_effect = SearchIndexError("failed")
            else:
                self.index.index_document.side_effect = SearchIndexError("failed")
            with self.assertLogs(level="ERROR"):
                item = await self.dispatch()
            item.ack.assert_not_awaited()
            item.reject.assert_awaited_once_with(requeue=False)
            self.assertEqual(self.consumer.search_failed, 1)

    async def test_duplicate_current_snapshot_is_safe_upsert(self):
        (await self.dispatch()).ack.assert_awaited_once()
        (await self.dispatch()).ack.assert_awaited_once()
        self.assertEqual(self.index.index_document.await_count, 2)

    async def test_dual_stop_cancels_search_without_ack_or_reject(self):
        self.mq.queue = SimpleNamespace(consume=AsyncMock(return_value="rag"), cancel=AsyncMock())
        self.mq.search_queue = SimpleNamespace(consume=AsyncMock(return_value="search"), cancel=AsyncMock())
        entered = asyncio.Event()
        async def blocked(doc):
            entered.set()
            await asyncio.Event().wait()
        self.index.index_document.side_effect = blocked
        await self.consumer.start(search=True)
        await self.consumer.start(search=True)
        item = incoming(self.task)
        running = asyncio.create_task(self.mq._handle_message(item, self.consumer._handle_search, model=SearchIndexMessage))
        await entered.wait()
        await self.consumer.stop()
        self.assertTrue(running.cancelled())
        item.ack.assert_not_awaited()
        item.reject.assert_not_awaited()
        self.mq.queue.cancel.assert_awaited_once()
        self.mq.search_queue.cancel.assert_awaited_once()
        self.assertFalse(self.consumer.active)

    async def test_partial_subscription_failure_cancels_previous_rag(self):
        mq = SimpleNamespace(consume=AsyncMock(return_value="rag"),
                             consume_search=AsyncMock(side_effect=RabbitMQError("failed")), cancel_consumer=AsyncMock())
        consumer = DocumentPipelineConsumer(mq, self.fixture.pipeline)
        with self.assertRaises(RabbitMQError):
            await consumer.start(search=True)
        mq.cancel_consumer.assert_awaited_once_with("rag")
        self.assertIsNone(consumer.tag)


class RoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_four_routes_preserve_persistence_and_task_id(self):
        mq = RabbitMQ(config())
        mq.exchange = SimpleNamespace(publish=AsyncMock())
        mq.search_exchange = SimpleNamespace(publish=AsyncMock())
        pairs = [(ReindexMessage(document_ids=["123"]), mq.exchange, mq.topology.routing_key),
                 (ReindexMessage(type="DELETE_BY_DOC_IDS", document_ids=["123"]), mq.exchange, mq.topology.delete_routing_key),
                 (search_task(), mq.search_exchange, mq.topology.search_routing_key),
                 (SearchIndexMessage(type="DELETE", document_id="123"), mq.search_exchange, mq.topology.search_delete_routing_key)]
        for task, exchange, route in pairs:
            await mq.publish(task)
            args, kwargs = exchange.publish.await_args
            self.assertEqual(kwargs["routing_key"], route)
            self.assertTrue(kwargs["mandatory"])
            self.assertEqual(args[0].message_id, str(task.task_id))
            self.assertEqual(args[0].delivery_mode.value, 2)

    async def test_search_missing_snapshot_and_oversized_message_reject_before_handler(self):
        mq = RabbitMQ(config())
        for body in (b'{"type":"INDEX","documentId":"0"}', b"x" * 16385):
            item = SimpleNamespace(body=body, ack=AsyncMock(), reject=AsyncMock())
            handler = AsyncMock()
            with self.assertLogs(level="ERROR"):
                await mq._handle_message(item, handler, model=SearchIndexMessage)
            handler.assert_not_awaited()
            item.reject.assert_awaited_once_with(requeue=False)
            item.ack.assert_not_awaited()

    async def test_large_metadata_rejected_before_broker_publish(self):
        mq = RabbitMQ(config())
        mq.search_exchange = SimpleNamespace(publish=AsyncMock())
        task = SearchIndexMessage(type="INDEX", document_id="123", document=SearchDocument.model_validate(
            {**snapshot().model_dump(), "title": "a" * 17000}))
        with self.assertRaises(RabbitMQError):
            await mq.publish(task)
        mq.search_exchange.publish.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
