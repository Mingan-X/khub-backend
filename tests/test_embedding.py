import asyncio
import json
import unittest
from unittest.mock import AsyncMock, create_autospec, patch

import httpx2
from langchain_core.embeddings import Embeddings
from pydantic import ValidationError

from app.core.config import Settings
from app.core.embedding import create_embedding_service
from app.pipeline.embedding import (
    EmbeddingError, EmbeddingInputError, EmbeddingNotConfiguredError, EmbeddingService,
)
from app.pipeline.types import DocumentChunk


def config(**changes):
    """构造隔离配置；测试Key只用于假传输，不访问云服务。"""
    return Settings(_env_file=None, mongo_uri="mongodb://localhost", **changes)


class EmbeddingTests(unittest.IsolatedAsyncioTestCase):
    """真实业务函数与框架协议的离线验证。"""

    def setUp(self):
        self.backend = create_autospec(Embeddings, instance=True)
        self.backend.aembed_documents.return_value = [[1, 0], [0, 1]]
        self.service = EmbeddingService(self.backend, dimension=2, total_timeout=1)

    async def test_input_and_output_are_not_mutated(self):
        """一次调用框架，转换成向量元组，不改输入/框架原结果。"""
        texts = ["# First\n\nText", "Second"]
        vectors = await self.service.embed_batch(texts)
        self.assertEqual(vectors, [(1.0, 0.0), (0.0, 1.0)])
        self.assertEqual(texts, ["# First\n\nText", "Second"])
        self.assertEqual(self.backend.aembed_documents.return_value, [[1, 0], [0, 1]])
        self.backend.aembed_documents.assert_awaited_once_with(texts)

    async def test_empty_input_needs_no_configured_provider(self):
        """无输入直接返回空结果，不把它解释为模型可用。"""
        service = EmbeddingService(None, 1024, 1)
        self.assertEqual(await service.embed_batch([]), [])
        with self.assertRaises(EmbeddingNotConfiguredError):
            await service.embed_batch(["Text"])

    async def test_bad_inputs_never_call_provider(self):
        """字符串本身/空白/错误元素/超量输入在调用前拒绝。"""
        for value in ("text", [None], ["  "], [123], ["text"] * 10001):
            with self.assertRaises(EmbeddingInputError):
                await self.service.embed_batch(value)
        self.backend.aembed_documents.assert_not_awaited()

    async def test_malformed_vectors_are_rejected(self):
        """数量、维数、类型、非有限值和全零都不能算成功。"""
        outputs = [None, [], [[1, 0]], [[1, 0], [1]], [[1, 0], ["1", 0]],
                   [[1, 0], [True, 0]], [[1, 0], [float("nan"), 1]],
                   [[1, 0], [float("inf"), 1]], [[1, 0], [0, 0]]]
        for value in outputs:
            self.backend.aembed_documents.return_value = value
            with self.assertRaises(EmbeddingError):
                await self.service.embed_batch(["First", "Second"])

    async def test_provider_failure_is_sanitized(self):
        """传播请求失败，不把原异常中的密钥/正文放入错误消息。"""
        self.backend.aembed_documents.side_effect = RuntimeError("private-key-and-text")
        with self.assertRaises(EmbeddingError) as caught:
            await self.service.embed_batch(["First"])
        self.assertNotIn("private-key-and-text", str(caught.exception))
        self.assertIn("RuntimeError", str(caught.exception))

    async def test_total_timeout_and_cancellation(self):
        """整体等待有预算；调用取消保持取消语义。"""
        async def slow(texts):
            await asyncio.sleep(1)
        self.service.total_timeout = 0.01
        self.backend.aembed_documents.side_effect = slow
        with self.assertRaises(EmbeddingError):
            await self.service.embed_batch(["Text"])
        self.backend.aembed_documents.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.service.embed_batch(["Text"])

    async def test_frozen_chunks_are_copied_with_vectors(self):
        """给新模型绑定向量，原块正文、ID和None向量保持。"""
        chunks = [DocumentChunk(
            chunk_id=char * 64, document_id="123", document_title="Test", content=char,
            chunk_index=index, total_chunks=2, doc_status=1,
        ) for index, char in enumerate(("a", "b"))]
        result = await self.service.embed_chunks(chunks)
        self.assertEqual([chunk.embedding for chunk in result], [(1.0, 0.0), (0.0, 1.0)])
        self.assertTrue(all(chunk.embedding is None for chunk in chunks))
        self.assertEqual([chunk.chunk_id for chunk in result], [chunk.chunk_id for chunk in chunks])
        self.assertEqual([chunk.content for chunk in result], ["a", "b"])

    async def test_single_text_reuses_validation(self):
        """单条包装返回一个向量，仍通过相同校验。"""
        self.backend.aembed_documents.return_value = [[1, 0]]
        self.assertEqual(await self.service.embed("Text"), (1.0, 0.0))

    async def test_unconfigured_factory_does_not_create_model(self):
        """缺Key或地址不会创建框架模型，正常应用仍可初始化。"""
        with patch("app.core.embedding.OpenAIEmbeddings") as model:
            async with create_embedding_service(config()) as service:
                self.assertFalse(service.configured)
                with self.assertRaises(EmbeddingNotConfiguredError):
                    await service.embed_batch(["Text"])
            model.assert_not_called()

    async def test_real_framework_batches_raw_strings_and_closes_http(self):
        """真实LangChain/SDK跑23条，只有HTTP传输替身：10+10+3。"""
        batches = []

        async def handle(request):
            body = json.loads(request.content)
            self.assertEqual(body["model"], "text-embedding-v4")
            self.assertEqual(body["dimensions"], 1024)
            self.assertEqual(body["encoding_format"], "float")
            self.assertEqual(request.headers["authorization"], "Bearer test-key")
            batches.append(body["input"])
            data = [{"index": index, "object": "embedding",
                     "embedding": [float(int(text.removeprefix("row-")) + 1)] + [0.0] * 1023}
                    for index, text in enumerate(body["input"])]
            return httpx2.Response(200, json={"data": data, "model": "text-embedding-v4",
                                             "object": "list", "usage": {"total_tokens": len(data)}})

        settings = config(embedding_api_key="test-key", embedding_base_url="https://embedding.test.invalid/v1",
                          embedding_max_retries=0)
        async with create_embedding_service(settings, transport=httpx2.MockTransport(handle)) as service:
            http = service.embeddings.http_async_client
            self.assertIsNone(service.embeddings.client)
            self.assertEqual(service.embeddings.request_timeout.connect, 5.0)
            vectors = await service.embed_batch([f"row-{index}" for index in range(23)])
            self.assertEqual([len(batch) for batch in batches], [10, 10, 3])
            self.assertEqual([vector[0] for vector in vectors], list(range(1, 24)))
            self.assertTrue(all(len(vector) == 1024 for vector in vectors))
        self.assertTrue(http.is_closed)
        self.assertFalse(service.configured)

    async def test_constructor_failure_closes_transport(self):
        """框架初始化失败也关闭已经创建的HTTP资源。"""
        class Transport(httpx2.MockTransport):
            closed = False
            async def aclose(self):
                self.closed = True
                await super().aclose()
        transport = Transport(lambda request: httpx2.Response(200))
        settings = config(embedding_api_key="test-key", embedding_base_url="https://embedding.test.invalid/v1")
        with patch("app.core.embedding.OpenAIEmbeddings", side_effect=RuntimeError()):
            with self.assertRaises(RuntimeError):
                async with create_embedding_service(settings, transport=transport):
                    self.fail("初始化应该失败")
        self.assertTrue(transport.closed)

    async def test_config_rejects_bad_url_batch_or_dimension(self):
        """v4批量/维数及URL格式提前校验。"""
        for changes in ({"embedding_batch_size": 11}, {"embedding_dimension": 999},
                        {"embedding_base_url": "http://example.invalid/v1"},
                        {"embedding_base_url": "https://user:password@example.invalid/v1"},
                        {"embedding_base_url": "https://example.invalid/v1?key=secret"},
                        {"embedding_base_url": "https://{WorkspaceId}.example.invalid/v1"},
                        {"embedding_model": "   "}):
            with self.assertRaises(ValidationError):
                config(**changes)
        self.assertIsNone(config(embedding_base_url="").embedding_base_url)


if __name__ == "__main__":
    unittest.main()
