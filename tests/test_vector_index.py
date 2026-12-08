"""块索引的离线边界测试，以及真实 Elastic SDK/helper 的 HTTP 协议测试。"""

import asyncio
import copy
import json
import unittest
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from aiohttp import web
from elastic_transport import ApiResponseMeta, NodeConfig
from elasticsearch import AsyncElasticsearch, BadRequestError, NotFoundError
from fastapi import FastAPI
from pydantic import ValidationError

from app.core.config import Settings
from app.core.elasticsearch import create_vector_index_service, get_vector_index_service, get_search_index_service
from app.pipeline.chunking import ChunkingService
from app.pipeline.types import DocumentChunk, PipelineDocument
from app.pipeline.vector_index import VectorIndexError, VectorIndexInputError, VectorIndexService


def config(**changes):
    """隔离本机 .env，默认使用不对应真实供应商的二维测试向量空间。"""
    return Settings(_env_file=None, mongo_uri="mongodb://localhost",
                    embedding_model="test-space", embedding_dimension=2,
                    **{"elasticsearch_enabled": True, **changes})


def chunk(index=0, total=1, **changes):
    """构造稳定ID、正确关联及向量的块；不调用Embedding。"""
    fields = dict(chunk_id=sha256(f"123:{index}".encode()).hexdigest(), document_id="123",
                  document_title="Policy", content=f"Text {index}", chunk_index=index,
                  total_chunks=total, doc_status=1, is_public=True, embedding=(1, 0))
    return DocumentChunk(**{**fields, **changes})


def api_error(cls, status, kind):
    """使用 SDK 真实异常类型，错误类型从响应 body 读取。"""
    return cls("request failed", ApiResponseMeta(status, "1.1", {}, 0,
               NodeConfig("http", "localhost", 9200)), {"error": {"type": kind}})


class VectorIndexTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        """仅替换网络边界；业务服务和输入模型均为真实实现。"""
        self.client = SimpleNamespace(
            info=AsyncMock(return_value={"version": {"number": "9.5.6"}}),
            indices=SimpleNamespace(exists=AsyncMock(return_value=False),
                                    create=AsyncMock(), get_mapping=AsyncMock()),
            get=AsyncMock(), delete_by_query=AsyncMock(),
            cluster=SimpleNamespace(health=AsyncMock(return_value={"status": "green"})),
        )
        self.service = VectorIndexService(self.client, config())
        self.client.indices.get_mapping.return_value = {"kh_chunk": {"mappings": self.service._mapping()}}

    async def test_initialize_creates_mapping_and_checks_existing(self):
        """建图后读回；已有索引不重复创建，但仍核对向量空间。"""
        await self.service.initialize()
        args = self.client.indices.create.await_args.kwargs
        self.assertEqual(args["mappings"]["properties"]["embedding"]["dims"], 2)
        self.assertFalse(args["settings"]["index.mapping.exclude_source_vectors"])
        self.client.indices.exists.return_value = True
        await self.service.initialize()
        self.client.indices.create.assert_awaited_once()
        self.assertEqual(self.client.indices.get_mapping.await_count, 2)

    async def test_wrong_server_or_mapping_prevents_start(self):
        """同维不同模型、错误分词器或向量配置不能混用。"""
        self.client.info.return_value = {"version": {"number": "8.19.2"}}
        with self.assertRaises(VectorIndexError):
            await self.service.initialize()
        self.client.info.return_value = {"version": {"number": "9.5.6"}}
        for path, value in (("model", "other-model"), ("dims", 3), ("analyzer", "standard")):
            mapping = copy.deepcopy(self.service._mapping())
            if path == "model":
                mapping["_meta"]["embedding_model"] = value
            elif path == "dims":
                mapping["properties"]["embedding"]["dims"] = value
            else:
                mapping["properties"]["content"]["analyzer"] = value
            self.client.indices.get_mapping.return_value = {"kh_chunk": {"mappings": mapping}}
            with self.assertRaises(VectorIndexError):
                await self.service.initialize()

    async def test_concurrent_index_creation_still_checks_winner(self):
        """只容许真实的索引已存在冲突，其余400仍传播。"""
        self.client.indices.create.side_effect = api_error(
            BadRequestError, 400, "resource_already_exists_exception")
        await self.service.initialize()
        self.client.indices.create.side_effect = api_error(BadRequestError, 400, "mapper_parsing_exception")
        with self.assertRaises(VectorIndexError):
            await self.service.initialize()

    async def test_actions_keep_root_metadata_and_do_not_mutate_chunks(self):
        """固定ID和公开范围写入根层，源模型保持不变。"""
        block = chunk()
        before = block.model_dump()
        with patch("app.pipeline.vector_index.async_bulk", AsyncMock(return_value=(1, 0))) as bulk:
            self.assertEqual(await self.service.index_chunks([block]), 1)
            actions = bulk.await_args.args[1]
            self.assertEqual(actions[0]["_id"], block.chunk_id)
            self.assertEqual(actions[0]["_source"]["embedding"], [1.0, 0.0])
            self.assertTrue(actions[0]["_source"]["is_public"])
            self.assertNotIn("metadata", actions[0]["_source"])
            self.assertEqual(bulk.await_args.kwargs["refresh"], "wait_for")
        self.assertEqual(block.model_dump(), before)

    async def test_entire_input_is_validated_before_any_write(self):
        """坏向量、重复ID、非BIGINT和错误容器均不能部分先写。"""
        bad = [None, "text", [None], [chunk(), chunk()],
               [chunk(embedding=None)], [chunk(embedding=(1,))],
               [chunk(embedding=(0, 0))], [chunk(embedding=(float("nan"), 1))],
               [chunk(embedding=(float("inf"), 1))], [chunk(document_id="01")]]
        with patch("app.pipeline.vector_index.async_bulk", AsyncMock()) as bulk:
            self.assertEqual(await self.service.index_chunks([]), 0)
            for value in bad:
                with self.assertRaises(VectorIndexInputError):
                    await self.service.index_chunks(value)
            bulk.assert_not_awaited()

    async def test_failed_counts_and_sdk_error_are_not_success(self):
        """数量异常与SDK失败传播，错误消息不带原正文。"""
        for result in ((0, 0), (1, 1)):
            with patch("app.pipeline.vector_index.async_bulk", AsyncMock(return_value=result)):
                with self.assertRaises(VectorIndexError):
                    await self.service.index_chunks([chunk()])
        with patch("app.pipeline.vector_index.async_bulk", AsyncMock(side_effect=RuntimeError("private-text"))):
            with self.assertRaises(VectorIndexError) as caught:
                await self.service.index_chunks([chunk()])
            self.assertNotIn("private-text", str(caught.exception))

    async def test_timeout_and_cancellation_keep_failure_semantics(self):
        """超时终止整批；取消保留CancelledError供上层处理。"""
        async def slow(*args, **kwargs):
            await asyncio.sleep(1)
        self.service.config.elasticsearch_operation_timeout_seconds = 0.01
        with patch("app.pipeline.vector_index.async_bulk", slow):
            with self.assertRaises(VectorIndexError):
                await self.service.index_chunks([chunk()])
        with patch("app.pipeline.vector_index.async_bulk", AsyncMock(side_effect=asyncio.CancelledError())):
            with self.assertRaises(asyncio.CancelledError):
                await self.service.index_chunks([chunk()])

    async def test_read_missing_chunk_differs_from_missing_index(self):
        """记录404返回None；索引404是故障，不假装无结果。"""
        self.client.get.return_value = {"_source": {"content": "Text"}}
        self.assertEqual(await self.service.get_chunk(chunk().chunk_id), {"content": "Text"})
        self.client.get.side_effect = api_error(NotFoundError, 404, "document_missing_exception")
        self.assertIsNone(await self.service.get_chunk(chunk().chunk_id))
        self.client.get.side_effect = api_error(NotFoundError, 404, "index_not_found_exception")
        with self.assertRaises(VectorIndexError):
            await self.service.get_chunk(chunk().chunk_id)
        self.client.get.side_effect = api_error(NotFoundError, 404, "unknown_gateway_error")
        with self.assertRaises(VectorIndexError):
            await self.service.get_chunk(chunk().chunk_id)

    async def test_delete_uses_exact_doc_filter_and_checks_partial_failures(self):
        """删除只针对关联文档；冲突、超时和失败数组均拒绝。"""
        self.client.delete_by_query.return_value = {"deleted": 2, "failures": [], "version_conflicts": 0}
        self.assertEqual(await self.service.delete_by_doc_id("123"), 2)
        self.assertEqual(self.client.delete_by_query.await_args.kwargs["query"], {"term": {"document_id": "123"}})
        for extra in ({"timed_out": True}, {"failures": [{}]}, {"version_conflicts": 1}, {"deleted": None}):
            self.client.delete_by_query.return_value = {"deleted": 2, **extra}
            with self.assertRaises(VectorIndexError):
                await self.service.delete_by_doc_id("123")
        with self.assertRaises(VectorIndexInputError):
            await self.service.delete_by_doc_id("123 OR 1=1")

    async def test_disabled_factory_and_enabled_cleanup(self):
        """禁用不建客户端；启动失败与正常退出都释放连接。"""
        with patch("app.core.elasticsearch.AsyncElasticsearch") as constructor:
            async with create_vector_index_service(config(elasticsearch_enabled=False)) as service:
                self.assertEqual(await service.check(), {"status": "disabled"})
                with self.assertRaises(VectorIndexError):
                    await service.index_chunks([chunk()])
            constructor.assert_not_called()
        for failure in (None, VectorIndexError("mapping")):
            client = AsyncMock()
            client.__aenter__.return_value = client
            with patch("app.core.elasticsearch.AsyncElasticsearch", return_value=client), \
                    patch.object(VectorIndexService, "initialize", AsyncMock(side_effect=failure)), \
                    patch.object(VectorIndexService, "check", AsyncMock()):
                if failure:
                    with self.assertRaises(VectorIndexError):
                        async with create_vector_index_service(config()):
                            self.fail("不应启动")
                else:
                    async with create_vector_index_service(config()) as service:
                        self.assertIs(service.client, client)
                    self.assertIsNone(service.client)
            client.__aexit__.assert_awaited_once()

    async def test_health_route_reports_runtime_failure(self):
        """真实健康路由成功200，故障503，不依赖应用完整启动。"""
        from app.main import health_es
        app = FastAPI()
        app.get("/health/es")(health_es)
        app.dependency_overrides[get_vector_index_service] = lambda: self.service
        app.dependency_overrides[get_search_index_service] = lambda: SimpleNamespace(check=AsyncMock(return_value={"status": "ok"}))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            self.assertEqual((await http.get("/health/es")).status_code, 200)
            self.client.cluster.health.return_value = {"status": "red"}
            self.assertEqual((await http.get("/health/es")).status_code, 503)

    async def test_public_scope_propagates_through_chunking(self):
        """输入公开标记经真实分块传到块模型，默认值为私有。"""
        source = PipelineDocument(id="123", title="Policy", content="Text", status=1, is_public=True)
        self.assertTrue(ChunkingService(config()).chunk(source)[0].is_public)
        for changes in ({"elasticsearch_node": "http://user:secret@localhost:9200"},
                        {"elasticsearch_node": "http://localhost:9200/path"},
                        {"elasticsearch_chunk_index": "BadIndex"}):
            with self.assertRaises(ValidationError):
                config(**changes)

    async def test_replacement_writes_before_deleting_obsolete_ids(self):
        """保留本篇新ID，删除只匹配同文档的多余旧块。"""
        calls = []
        async def write(blocks):
            calls.append("write")
            return len(blocks)
        async def delete(**kwargs):
            calls.append("delete")
            self.assertEqual(kwargs["query"]["bool"]["filter"], [{"term": {"document_id": "123"}}])
            self.assertEqual(kwargs["query"]["bool"]["must_not"], [{"ids": {"values": [chunk().chunk_id]}}])
            return {"deleted": 3, "failures": [], "version_conflicts": 0}
        self.client.delete_by_query.side_effect = delete
        with patch.object(self.service, "index_chunks", write):
            self.assertEqual(await self.service.replace_document_chunks("123", [chunk()]), 1)
        self.assertEqual(calls, ["write", "delete"])

    async def test_failed_replacement_does_not_continue_cleanup(self):
        """失败写入保留旧块，不继续清空索引。"""
        with patch.object(self.service, "index_chunks", AsyncMock(side_effect=VectorIndexError())):
            with self.assertRaises(VectorIndexError):
                await self.service.replace_document_chunks("123", [chunk()])
        self.client.delete_by_query.assert_not_awaited()

    async def test_replacement_rejects_cross_doc_and_empty_removes_all(self):
        """不能误写其他文档；空结果只清理本篇。"""
        with self.assertRaises(VectorIndexInputError):
            await self.service.replace_document_chunks("456", [chunk()])
        self.client.delete_by_query.assert_not_awaited()
        with patch.object(self.service, "delete_by_doc_id", AsyncMock(return_value=3)) as delete:
            self.assertEqual(await self.service.replace_document_chunks("123", []), 0)
            delete.assert_awaited_once_with("123")

    async def test_cleanup_partial_failure_is_not_success(self):
        """新块已保存后清理失败仍必须传播，让任务进入失败路径。"""
        self.client.delete_by_query.return_value = {"deleted": 1, "version_conflicts": 1}
        with patch.object(self.service, "index_chunks", AsyncMock(return_value=1)):
            with self.assertRaises(VectorIndexError):
                await self.service.replace_document_chunks("123", [chunk()])


class RealHelperTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_sdk_splits_serializes_and_propagates_bulk_error(self):
        """真实SDK/helper发送100+3条NDJSON；仅ES服务器用本地HTTP替身。"""
        batches, reject = [], False

        async def handle(request):
            lines = [json.loads(line) for line in (await request.text()).splitlines()]
            headers, sources = lines[::2], lines[1::2]
            batches.append(len(sources))
            self.assertTrue(all(source["is_public"] for source in sources))
            items = []
            for operation in headers:
                item = {"_id": operation["index"]["_id"], "status": 400 if reject else 201}
                if reject:
                    item["error"] = {"type": "mapper_parsing_exception", "reason": "private-text"}
                items.append({"index": item})
            return web.json_response({"errors": reject, "items": items},
                                     headers={"X-Elastic-Product": "Elasticsearch"})

        app = web.Application()
        app.router.add_route("*", "/_bulk", handle)
        runner = web.AppRunner(app)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", 0).start()
            port = runner.addresses[0][1]
            async with AsyncElasticsearch(f"http://127.0.0.1:{port}", max_retries=0) as client:
                service = VectorIndexService(client, config())
                self.assertEqual(await service.index_chunks([chunk(i, 103) for i in range(103)]), 103)
                self.assertEqual(batches, [100, 3])
                reject = True
                with self.assertRaises(VectorIndexError) as caught:
                    await service.index_chunks([chunk()])
                self.assertIn("BulkIndexError", str(caught.exception))
                self.assertNotIn("private-text", str(caught.exception))
        finally:
            await runner.cleanup()


if __name__ == "__main__":
    unittest.main()
