from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx2
from fastapi import Request
from langchain_openai import OpenAIEmbeddings

from app.core.config import Settings
from app.pipeline.embedding import EmbeddingService


@asynccontextmanager
async def create_embedding_service(
    config: Settings, *, transport: httpx2.AsyncBaseTransport | None = None,
) -> AsyncGenerator[EmbeddingService, None]:
    """管理框架的HTTP客户端；配置未齐时保留明确不可调用的服务。

    transport允许测试替换网络传输，生产使用默认传输。
    不读取其他供应商Key，不在构造时请求模型。
    """
    key = config.embedding_api_key
    if key is None or not key.get_secret_value().strip() or config.embedding_base_url is None:
        yield EmbeddingService(None, config.embedding_dimension, config.embedding_total_timeout_seconds)
        return

    timeout = httpx2.Timeout(config.embedding_request_timeout_seconds, connect=5.0)
    async with httpx2.AsyncClient(
        timeout=timeout,
        trust_env=False, follow_redirects=False, transport=transport,
    ) as http:
        async def get_key() -> str:
            """框架支持异步Key回调；只创建异步SDK路径。"""
            return key.get_secret_value().strip()

        model = OpenAIEmbeddings(
            api_key=get_key,
            base_url=config.embedding_base_url,
            model=config.embedding_model,
            dimensions=config.embedding_dimension,
            chunk_size=config.embedding_batch_size,
            check_embedding_ctx_length=False,
            model_kwargs={"encoding_format": "float"},
            request_timeout=timeout,
            max_retries=config.embedding_max_retries,
            openai_proxy=None,
            http_async_client=http,
        )
        service = EmbeddingService(model, config.embedding_dimension, config.embedding_total_timeout_seconds)
        try:
            yield service
        finally:
            service.embeddings = None


async def get_embedding_service(request: Request) -> EmbeddingService:
    """取得应用生命周期中的服务，不触发向量化。"""
    return request.app.state.embedding_service
