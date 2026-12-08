"""V5 正式回归：真实框架HTTP传输替身、输入契约、PG复核、失败ACK与生命周期。

Neo4j 的实际事务/共享图语义在 verify_v5 显式真实验收，不用替身声称已验证。
"""

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aio_pika
import httpx2
from langchain_core.messages import AIMessage
from pydantic import ValidationError

import test_document_publish as publishing
import test_pipeline as pipeline_tests
from app.core.config import Settings
from app.core.extraction import create_extraction_service
from app.core.neo4j import create_graph_build_service
from app.mq.document_pipeline import DocumentPipelineConsumer
from app.mq.messages import KgBuildMessage
from app.mq.rabbitmq import RabbitMQ, RabbitMQError
from app.pipeline.chunking import ChunkingService
from app.pipeline.extraction import ExtractionError, ExtractionService
from app.pipeline.graph_build import ExtractedChunk, GraphBuildError, GraphBuildService, PreparedGraph
from app.pipeline.kg_schema import LlmExtraction, ExtractionResult, normalize_extraction
from app.pipeline.orchestrator import PipelineError


def config(**changes):
    return Settings(_env_file=None, mongo_uri="mongodb://localhost", **changes)


def raw_data():
    return {"entities": [{"name": "财务部", "type": "ORGANIZATION"}, {"name": "报销流程", "type": "PROCESS"}],
            "relations": [{"source": "财务部", "target": "报销流程", "relation": "RESPONSIBLE_FOR", "weight": 0.8}]}


def output(data=None, finish="stop"):
    return {"raw": AIMessage(content=json.dumps(raw_data() if data is None else data),
                             response_metadata={"finish_reason": finish}), "parsing_error": None}


def incoming(task):
    return SimpleNamespace(body=task.model_dump_json(by_alias=True).encode(), ack=AsyncMock(), reject=AsyncMock())


class ContractTests(unittest.TestCase):
    def test_kg_contract_is_camel_case_and_build_all_is_explicit(self):
        task = KgBuildMessage(type="BUILD_BY_DOC_IDS", document_ids=["123"])
        data = json.loads(task.model_dump_json(by_alias=True))
        self.assertEqual(set(data), {"taskId", "type", "documentIds"})
        self.assertEqual(KgBuildMessage.model_validate(data), task)
        self.assertIsNone(KgBuildMessage(type="BUILD_ALL").document_ids)

    def test_invalid_ids_empty_or_ambiguous_all_are_rejected(self):
        for changes in ({"type": "BUILD_BY_DOC_IDS"}, {"type": "DELETE_BY_DOC_IDS", "document_ids": []},
                        {"type": "BUILD_ALL", "document_ids": []}, {"type": "OTHER"},
                        {"type": "BUILD_BY_DOC_IDS", "document_ids": ["01"]},
                        {"type": "BUILD_BY_DOC_IDS", "document_ids": ["123", "123"]},
                        {"type": "BUILD_BY_DOC_IDS", "document_ids": [str(2**63)]}):
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                KgBuildMessage(**changes)

    def test_normalization_keeps_semantics_and_filters_dangling_endpoints(self):
        data = {"entities": [{"name": " A ", "type": "not_known", "aliases": [" a ", "", "a"]},
                             {"name": "B", "type": " process "}, {"name": "A"}, {"name": " "}],
                "relations": [{"source": " A ", "target": "B", "type": "USES"},
                              {"source": "A", "target": "B", "relation": "REQUIRES"},
                              {"source": "A", "target": "B", "relation": "unknown"},
                              {"source": "A", "target": "C", "relation": "USES"}]}
        result = normalize_extraction(LlmExtraction.model_validate(data), 12, 15)
        self.assertEqual([e.name for e in result.entities], ["A", "B"])
        self.assertEqual(result.entities[0].type, "CONCEPT")
        self.assertEqual(result.entities[0].aliases, ("a",))
        self.assertEqual([r.relation for r in result.relations], ["USES", "REQUIRES", "RELATED_TO"])

    def test_quantity_limits_apply_before_dangling_filter(self):
        result = normalize_extraction(LlmExtraction.model_validate(raw_data()), 1, 1)
        self.assertEqual(len(result.entities), 1)
        self.assertFalse(result.relations)

    def test_bad_structure_weight_and_type_are_not_successful_empty_output(self):
        values = [{}, {"entities": None, "relations": []}, {"entities": [{"name": 12}], "relations": []}]
        values += [{"entities": [], "relations": [{"source": "A", "target": "B", "weight": w}]}
                   for w in [-1, 2, True, "0.8", float("nan"), float("inf")]]
        for value in values:
            with self.subTest(value=value), self.assertRaises(ValidationError):
                LlmExtraction.model_validate(value)

    def test_config_rejects_credentials_in_url_and_invalid_budgets(self):
        for changes in ({"neo4j_uri": "bolt://user:secret@localhost:7687"},
                        {"neo4j_uri": "bolt://localhost:7687?secret=1"},
                        {"kg_base_url": "http://model.invalid/v1"},
                        {"kg_max_entities": 0}, {"kg_max_relations": 151}, {"neo4j_namespace": "other/graph"}):
            with self.assertRaises(ValidationError):
                config(**changes)


class ExtractionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.model = SimpleNamespace(ainvoke=AsyncMock(return_value=output()))
        self.service = ExtractionService(self.model)

    async def test_extract_has_context_and_utf16_budget(self):
        text = "a" * 3999 + "😀" + "TAIL"
        result = await self.service.extract(text, "Finance", "Policy")
        self.assertEqual(len(result.entities), 2)
        messages = self.model.ainvoke.await_args.args[0]
        self.assertIn("JSON Schema", messages[0].content)
        self.assertIn("Policy", messages[1].content)
        self.assertIn("Finance", messages[1].content)
        preview = messages[1].content.split("资料内容:\n")[1]
        self.assertEqual(preview, "a" * 3999)
        self.assertEqual(text[-4:], "TAIL")

    async def test_blank_input_does_not_need_model(self):
        self.assertEqual(await ExtractionService(None).extract(" \n", None, "Policy"), ExtractionResult())
        with self.assertRaises(ExtractionError):
            await ExtractionService(None).extract("content", None, "Policy")

    async def test_malformed_fenced_and_truncated_json_are_failures(self):
        for value in ("{\"entities\":[],\"relations\":[", "```json\n{}\n```", "{}"):
            self.model.ainvoke.return_value = {"raw": AIMessage(content=value, response_metadata={"finish_reason": "stop"}),
                                              "parsing_error": None}
            with self.assertRaises(ExtractionError):
                await self.service.extract("data", None, "Policy")

    async def test_non_stop_and_parser_failure_are_failures(self):
        for reason in ("length", "content_filter", None):
            self.model.ainvoke.return_value = output(finish=reason)
            with self.assertRaises(ExtractionError):
                await self.service.extract("data", None, "Policy")
        self.model.ainvoke.return_value = {**output(), "parsing_error": RuntimeError("secret")}
        with self.assertRaises(ExtractionError):
            await self.service.extract("data", None, "Policy")

    async def test_remote_failure_is_sanitized(self):
        self.model.ainvoke.side_effect = RuntimeError("secret-key-and-document")
        with self.assertRaises(ExtractionError) as caught:
            await self.service.extract("data", None, "Policy")
        self.assertNotIn("secret", str(caught.exception))

    async def test_timeout_and_cancel_are_distinct(self):
        async def blocked(*args):
            await asyncio.Event().wait()
        self.model.ainvoke.side_effect = blocked
        self.service.request_timeout = 0.01
        with self.assertRaises(ExtractionError):
            await self.service.extract("data", None, "Policy")
        self.model.ainvoke.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.service.extract("data", None, "Policy")

    async def test_real_sdk_json_mode_request_and_pydantic_response(self):
        calls = []
        async def handle(request):
            body = json.loads(request.content)
            calls.append(body)
            self.assertEqual(str(request.url), "https://kg.test.invalid/v1/chat/completions")
            self.assertEqual(body["response_format"], {"type": "json_object"})
            self.assertEqual(body["temperature"], 0.1)
            self.assertNotIn("enable_thinking", body)
            self.assertEqual(body["model"], "test-kg-model")
            self.assertEqual(request.headers["authorization"], "Bearer test-key")
            return httpx2.Response(200, json={"id": "test", "object": "chat.completion", "created": 1,
                "model": "test-kg-model", "choices": [{"index": 0, "finish_reason": "stop", "message": {
                    "role": "assistant", "content": json.dumps(raw_data())}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})
        async with create_extraction_service(config(kg_api_key="test-key", kg_base_url="https://kg.test.invalid/v1", kg_model="test-kg-model"),
                                              transport=httpx2.MockTransport(handle)) as service:
            self.assertEqual((await service.extract("财务部负责报销流程。", None, "Policy")).relations[0].relation,
                             "RESPONSIBLE_FOR")
        self.assertFalse(service.configured)
        self.assertEqual(len(calls), 1)

    async def test_real_sdk_failure_has_zero_retries(self):
        calls = []
        async def handle(request):
            calls.append(1)
            return httpx2.Response(503, json={"error": {"message": "secret-response", "type": "error"}})
        async with create_extraction_service(config(kg_api_key="test-key", kg_base_url="https://kg.test.invalid/v1", kg_model="test-kg-model"),
                                              transport=httpx2.MockTransport(handle)) as service:
            with self.assertRaises(ExtractionError) as caught:
                await service.extract("data", None, "Policy")
        self.assertEqual(len(calls), 1)
        self.assertNotIn("secret-response", str(caught.exception))
        self.assertEqual(caught.exception.http_status, 503)

    async def test_unconfigured_factory_never_creates_model(self):
        with patch("app.core.extraction.ChatOpenAI") as model:
            async with create_extraction_service(config()) as service:
                self.assertFalse(service.configured)
            model.assert_not_called()

    async def test_missing_model_is_unconfigured_even_with_key_and_address(self):
        for value in (None, "", " "):
            with patch("app.core.extraction.ChatOpenAI") as model:
                async with create_extraction_service(config(kg_api_key="test-key",
                    kg_base_url="https://kg.test.invalid/v1", kg_model=value)) as service:
                    self.assertFalse(service.configured)
                model.assert_not_called()


class OrchestratorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.fixture = pipeline_tests.OrchestratorTests()
        self.fixture.setUp()
        f = self.fixture
        self.model = SimpleNamespace(extract=AsyncMock(return_value=normalize_extraction(LlmExtraction.model_validate(raw_data()), 12, 15)))
        self.graph = GraphBuildService(None, config(), ChunkingService(config()), self.model)
        self.graph.replace_document = AsyncMock()
        self.graph.delete_document = AsyncMock()
        f.pipeline.graph_build = self.graph
        self.consumer = DocumentPipelineConsumer(RabbitMQ(config()), f.pipeline)
        self.task = KgBuildMessage(type="BUILD_BY_DOC_IDS", document_ids=["123"])

    async def dispatch(self, task=None):
        item = incoming(task or self.task)
        await self.consumer.rabbitmq._handle_message(item, self.consumer._handle_kg, model=KgBuildMessage)
        return item

    async def test_prepare_releases_pg_and_write_holds_pg_lock(self):
        f = self.fixture
        async def extract(*args):
            self.assertFalse(f.in_transaction)
            return normalize_extraction(LlmExtraction.model_validate(raw_data()), 12, 15)
        async def write(prepared):
            self.assertTrue(f.in_transaction)
            self.assertEqual(prepared.document.id, "123")
            self.assertEqual(len(prepared.parts), 1)
        self.model.extract.side_effect = extract
        self.graph.replace_document.side_effect = write
        (await self.dispatch()).ack.assert_awaited_once()
        first, second = [c.args[0] for c in f.db.scalars.await_args_list]
        self.assertNotIn("FOR UPDATE", str(first))
        self.assertIn("FOR UPDATE", str(second))
        self.assertEqual(self.consumer.kg_completed, 1)

    async def test_body_version_and_metadata_change_keep_previous_graph(self):
        for change in ("version", "title", "summary", "updated_at"):
            self.setUp()
            async def extract(*args):
                if change == "version": self.fixture.body["version"] += 1
                else: setattr(self.fixture.doc, change, "changed")
                return ExtractionResult()
            self.model.extract.side_effect = extract
            with self.assertLogs(level="ERROR"):
                item = await self.dispatch()
            item.ack.assert_not_awaited()
            item.reject.assert_awaited_once_with(requeue=False)
            self.graph.replace_document.assert_not_awaited()
            self.graph.delete_document.assert_not_awaited()

    async def test_model_failure_keeps_old_graph_and_is_not_acknowledged(self):
        self.model.extract.side_effect = ExtractionError("failed")
        with self.assertLogs(level="ERROR"):
            item = await self.dispatch()
        item.ack.assert_not_awaited()
        item.reject.assert_awaited_once_with(requeue=False)
        self.graph.replace_document.assert_not_awaited()
        self.graph.delete_document.assert_not_awaited()
        self.assertEqual(self.consumer.kg_failed, 1)

    async def test_graph_failure_reaches_dead_letter_boundary(self):
        self.graph.replace_document.side_effect = GraphBuildError("failed")
        with self.assertLogs(level="ERROR"):
            item = await self.dispatch()
        item.reject.assert_awaited_once_with(requeue=False)
        item.ack.assert_not_awaited()

    async def test_missing_body_fails_before_cleanup(self):
        self.fixture.body = None
        with self.assertLogs(level="ERROR"):
            item = await self.dispatch()
        item.reject.assert_awaited_once_with(requeue=False)
        self.model.extract.assert_not_awaited()
        self.graph.delete_document.assert_not_awaited()

    async def test_deleted_late_build_only_cleans_without_model(self):
        self.fixture.doc.deleted = True
        (await self.dispatch()).ack.assert_awaited_once()
        self.model.extract.assert_not_awaited()
        self.graph.replace_document.assert_not_awaited()
        self.graph.delete_document.assert_awaited_once_with("123")

    async def test_deleted_during_prepare_cleans_instead_of_writing(self):
        async def extract(*args):
            self.fixture.doc.deleted = True
            return ExtractionResult()
        self.model.extract.side_effect = extract
        (await self.dispatch()).ack.assert_awaited_once()
        self.graph.replace_document.assert_not_awaited()
        self.graph.delete_document.assert_awaited_once_with("123")

    async def test_active_document_ignores_late_delete(self):
        (await self.dispatch(KgBuildMessage(type="DELETE_BY_DOC_IDS", document_ids=["123"]))).ack.assert_awaited_once()
        self.graph.delete_document.assert_not_awaited()
        self.model.extract.assert_not_awaited()
        self.assertIn("FOR UPDATE", str(self.fixture.db.scalars.await_args.args[0]))

    async def test_delete_failure_is_not_acknowledged(self):
        self.fixture.doc.deleted = True
        self.graph.delete_document.side_effect = GraphBuildError("failed")
        with self.assertLogs(level="ERROR"):
            item = await self.dispatch(KgBuildMessage(type="DELETE_BY_DOC_IDS", document_ids=["123"]))
        item.reject.assert_awaited_once_with(requeue=False)
        item.ack.assert_not_awaited()

    async def test_duplicate_build_is_same_owned_input(self):
        (await self.dispatch()).ack.assert_awaited_once()
        (await self.dispatch()).ack.assert_awaited_once()
        self.assertEqual(self.graph.replace_document.await_args_list[0].args[0],
                         self.graph.replace_document.await_args_list[1].args[0])

    async def test_build_all_uses_high_water_id_and_paging(self):
        f = self.fixture
        ceiling = MagicMock(); ceiling.scalar_one.return_value = 250
        f.db.execute = AsyncMock(return_value=ceiling)
        results = []
        for ids in ([123, 200], [250]):
            r = MagicMock(); r.all.return_value = ids; results.append(r)
        f.db.scalars.side_effect = results
        self.assertEqual([value async for value in f.pipeline._all_kg_ids()], ["123", "200", "250"])
        statements = [str(c.args[0]) for c in f.db.scalars.await_args_list]
        self.assertTrue(all("ORDER BY" in s and "LIMIT" in s for s in statements))

    async def test_multi_document_message_stops_after_first_failure(self):
        self.model.extract.side_effect = ExtractionError("failed")
        with self.assertLogs(level="ERROR"):
            item = await self.dispatch(KgBuildMessage(type="BUILD_BY_DOC_IDS", document_ids=["123", "456"]))
        item.reject.assert_awaited_once_with(requeue=False)
        self.assertEqual(self.fixture.sessions.call_count, 1)
        self.assertEqual(self.model.extract.await_count, 1)

    async def test_second_chunk_failure_never_starts_graph_replacement(self):
        self.fixture.body["content"] = "# 第一章\n\n财务部负责报销流程。\n\n# 第二章\n\n报销流程使用报销平台。"
        self.model.extract.side_effect = [ExtractionResult(), ExtractionError("second failed")]
        with self.assertLogs(level="ERROR"):
            item = await self.dispatch()
        self.assertEqual(self.model.extract.await_count, 2)
        self.graph.replace_document.assert_not_awaited()
        self.graph.delete_document.assert_not_awaited()
        item.ack.assert_not_awaited()

    async def test_empty_build_all_succeeds_without_graph_operations(self):
        ceiling = MagicMock(); ceiling.scalar_one.return_value = None
        self.fixture.db.execute = AsyncMock(return_value=ceiling)
        (await self.dispatch(KgBuildMessage(type="BUILD_ALL"))).ack.assert_awaited_once()
        self.model.extract.assert_not_awaited()
        self.graph.delete_document.assert_not_awaited()

    async def test_cancel_stops_kg_without_ack_reject_or_failure_count(self):
        mq = self.consumer.rabbitmq
        mq.kg_queue = SimpleNamespace(consume=AsyncMock(return_value="kg"), cancel=AsyncMock())
        entered = asyncio.Event()
        async def blocked(*args):
            entered.set(); await asyncio.Event().wait()
        self.model.extract.side_effect = blocked
        await self.consumer.start(rag=False, kg=True)
        item = incoming(self.task)
        running = asyncio.create_task(mq._handle_message(item, self.consumer._handle_kg, model=KgBuildMessage))
        await entered.wait()
        await self.consumer.stop()
        self.assertTrue(running.cancelled())
        item.ack.assert_not_awaited(); item.reject.assert_not_awaited()
        self.assertEqual(self.consumer.kg_failed, 0)
        self.assertFalse(self.consumer.active)


class GraphBoundaryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = SimpleNamespace(execute_write=AsyncMock(), execute_read=AsyncMock(),
                                       cancel=MagicMock(), close=AsyncMock())
        self.driver = SimpleNamespace(session=MagicMock(return_value=self.session))
        self.graph = GraphBuildService(self.driver, config(), ChunkingService(config()), ExtractionService(None))

    async def test_operation_failure_is_sanitized_and_closes_session(self):
        self.session.execute_write.side_effect = RuntimeError("secret-connection")
        with self.assertRaises(GraphBuildError) as caught:
            await self.graph.delete_document("123")
        self.assertNotIn("secret", str(caught.exception))
        self.session.close.assert_awaited_once()

    async def test_operation_cancel_uses_official_session_cancel(self):
        self.session.execute_write.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.graph.delete_document("123")
        self.session.cancel.assert_called_once()
        self.session.close.assert_awaited_once()

    async def test_operation_timeout_cancels_session(self):
        self.graph.config.neo4j_operation_timeout_seconds = 0.01
        async def blocked(*args): await asyncio.Event().wait()
        self.session.execute_write.side_effect = blocked
        with self.assertRaises(GraphBuildError): await self.graph.delete_document("123")
        self.session.cancel.assert_called_once()

    async def test_close_failure_preserves_primary_cancellation(self):
        self.session.execute_write.side_effect = asyncio.CancelledError()
        self.session.close.side_effect = RuntimeError("secret-close-response")
        with self.assertLogs(level="WARNING"), self.assertRaises(asyncio.CancelledError):
            await self.graph.delete_document("123")
        self.session.cancel.assert_called_once()

    async def test_close_failure_after_success_is_sanitized_failure(self):
        self.session.close.side_effect = RuntimeError("secret-close-response")
        with self.assertRaises(GraphBuildError) as caught:
            await self.graph.delete_document("123")
        self.assertNotIn("secret-close-response", str(caught.exception))

    async def test_disabled_operations_fail_and_health_is_disabled(self):
        self.graph.driver = None
        self.graph.config.neo4j_enabled = False
        self.assertEqual(await self.graph.check(), {"status": "disabled"})
        with self.assertRaises(GraphBuildError): await self.graph.delete_document("123")

    async def test_invalid_prepared_graph_fails_before_driver_session(self):
        f = pipeline_tests.OrchestratorTests(); f.setUp()
        p = f.pipeline.chunking.chunk((await f.pipeline._snapshot(f.db, "123")).document)[0]
        data = {"document": (await f.pipeline._snapshot(f.db, "123")).document, "parts": [{
            "chunk": {**p.model_dump(), "document_id": "456"}, "extraction": ExtractionResult()}]}
        with self.assertRaises(ValidationError): PreparedGraph.model_validate(data)
        self.driver.session.assert_not_called()

    async def test_missing_password_never_creates_driver(self):
        with patch("app.core.neo4j.AsyncGraphDatabase.driver") as factory:
            with self.assertRaises(GraphBuildError):
                async with create_graph_build_service(config(), ExtractionService(None)): pass
            factory.assert_not_called()

    async def test_factory_initialization_failure_releases_driver(self):
        context = MagicMock(); context.__aenter__.return_value = self.driver
        with patch("app.core.neo4j.AsyncGraphDatabase.driver", return_value=context), \
             patch.object(GraphBuildService, "initialize", side_effect=GraphBuildError("failed")):
            with self.assertRaises(GraphBuildError):
                async with create_graph_build_service(config(neo4j_password="test-password"), ExtractionService(None)): pass
        context.__aexit__.assert_awaited_once()


class PublishAndRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_three_task_confirmations_preserve_original_meanings(self):
        f = publishing.PublishTests(); f.setUp()
        response = await f.request(); data = response.json()
        tasks = [c.args[0] for c in f.rabbitmq.publish.await_args_list]
        self.assertEqual([t.type for t in tasks], ["BY_DOC_IDS", "INDEX", "BUILD_BY_DOC_IDS"])
        self.assertEqual([str(t.task_id) for t in tasks], [data["indexTaskId"], data["searchTaskId"], data["kgTaskId"]])
        self.assertEqual(len({t.task_id for t in tasks}), 3)
        self.assertEqual([data[k] for k in ["indexTaskStatus", "searchTaskStatus", "kgTaskStatus"]], ["queued"] * 3)

    async def test_each_route_failure_is_independent_after_pg_commit(self):
        for failed_type in ("BY_DOC_IDS", "INDEX", "BUILD_BY_DOC_IDS"):
            f = publishing.PublishTests(); f.setUp()
            async def send(task):
                self.assertTrue(f.committed)
                if task.type == failed_type: raise RabbitMQError("not confirmed")
            f.rabbitmq.publish.side_effect = send
            with self.assertLogs(level="WARNING"): data = (await f.request()).json()
            self.assertEqual(data["status"], 1)
            self.assertEqual(f.rabbitmq.publish.await_count, 3)
            for kind, typ in (("index", "BY_DOC_IDS"), ("search", "INDEX"), ("kg", "BUILD_BY_DOC_IDS")):
                self.assertEqual(data[kind+"TaskStatus"], "unconfirmed" if typ == failed_type else "queued")

    async def test_kg_routes_are_persistent_and_mandatory(self):
        mq = RabbitMQ(config()); mq.kg_exchange = SimpleNamespace(publish=AsyncMock())
        for kind in ("BUILD_BY_DOC_IDS", "DELETE_BY_DOC_IDS", "BUILD_ALL"):
            task = KgBuildMessage(type=kind, **({} if kind == "BUILD_ALL" else {"document_ids": ["123"]}))
            await mq.publish(task)
            message = mq.kg_exchange.publish.await_args.args[0]
            self.assertEqual(KgBuildMessage.model_validate_json(message.body), task)
            self.assertEqual(message.delivery_mode, aio_pika.DeliveryMode.PERSISTENT)
            self.assertEqual(message.message_id, str(task.task_id))
            self.assertTrue(mq.kg_exchange.publish.await_args.kwargs["mandatory"])
            self.assertEqual(mq.kg_exchange.publish.await_args.kwargs["routing_key"],
                             mq.topology.kg_delete_routing_key if kind == "DELETE_BY_DOC_IDS" else mq.topology.kg_routing_key)

    async def test_bad_kg_message_rejects_before_business(self):
        mq = RabbitMQ(config()); handler = AsyncMock()
        for body in (b'{"type":"BUILD_BY_DOC_IDS"}', b'x' * 17000):
            item = SimpleNamespace(body=body, ack=AsyncMock(), reject=AsyncMock())
            with self.assertLogs(level="ERROR"): await mq._handle_message(item, handler, model=KgBuildMessage)
            item.reject.assert_awaited_once_with(requeue=False); item.ack.assert_not_awaited()
        handler.assert_not_awaited()

    async def test_partial_kg_subscription_failure_cancels_previous_two(self):
        mq = SimpleNamespace(consume=AsyncMock(return_value="rag"), consume_search=AsyncMock(return_value="search"),
            consume_kg=AsyncMock(side_effect=RabbitMQError("failed")), cancel_consumer=AsyncMock())
        consumer = DocumentPipelineConsumer(mq, SimpleNamespace())
        with self.assertRaises(RabbitMQError): await consumer.start(search=True, kg=True)
        self.assertEqual(mq.cancel_consumer.await_count, 2)
        self.assertIsNone(consumer.tag); self.assertIsNone(consumer.search_tag); self.assertIsNone(consumer.kg_tag)


if __name__ == "__main__":
    unittest.main()
