"""Elastic Python 客户端的应用生命周期与 FastAPI 依赖入口。"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from elasticsearch import AsyncElasticsearch
from fastapi import Request

from app.core.config import Settings
from app.pipeline.vector_index import VectorIndexService
from app.pipeline.search_index import SearchIndexService
from app.pipeline.fulltext_index import FullTextIndexService


@asynccontextmanager
async def create_vector_index_service(config: Settings) -> AsyncGenerator[VectorIndexService, None]:
    """共享一条客户端生命周期；初始化失败和正常退出都关闭连接。"""
    if not config.elasticsearch_enabled:
        yield VectorIndexService(None, config)
        return
    async with AsyncElasticsearch(
        config.elasticsearch_node,
        request_timeout=config.elasticsearch_request_timeout_seconds,
        max_retries=2, retry_on_timeout=False, retry_on_status=(502, 503, 504),
    ) as client:
        service = VectorIndexService(client, config)
        try:
            await service.initialize()
            await service.check()
            yield service
        finally:
            service.client = None


async def get_vector_index_service(request: Request) -> VectorIndexService:
    """取得启动时准备的业务服务，不新建客户端或触发索引任务。"""
    return request.app.state.vector_index_service


@asynccontextmanager
async def create_search_index_service(vector: VectorIndexService, config: Settings) -> AsyncGenerator[SearchIndexService, None]:
    """复用已采用的 ES 客户端；初始化失败自动退出，不创建第二条连接。"""
    service = FullTextIndexService(vector.client, config)
    try:
        if config.elasticsearch_enabled:
            await service.initialize()
            await service.check()
        yield service
    finally:
        service.client = None


async def get_search_index_service(request: Request) -> SearchIndexService:
    """取得 lifespan 的搜索写入服务；未新增搜索查询路由。"""
    return request.app.state.search_index_service
