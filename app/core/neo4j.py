"""官方 Neo4j AsyncDriver 的共享池生命周期；Session 不跨任务共享。"""

from contextlib import asynccontextmanager

from fastapi import Request
from neo4j import AsyncGraphDatabase

from app.core.config import Settings
from app.pipeline.chunking import ChunkingService
from app.pipeline.extraction import ExtractionService
from app.pipeline.graph_build import GraphBuildService, GraphBuildError


@asynccontextmanager
async def create_graph_build_service(config: Settings, extraction: ExtractionService):
    """启用时验证认证/唯一约束；失败释放连接，不把不可用当成功跳过。"""
    chunking = ChunkingService(config)
    if not config.neo4j_enabled:
        yield GraphBuildService(None, config, chunking, extraction)
        return
    if config.neo4j_password is None or not config.neo4j_password.get_secret_value().strip():
        raise GraphBuildError("请在本机配置 NEO4J_PASSWORD")
    async with AsyncGraphDatabase.driver(config.neo4j_uri,
        auth=(config.neo4j_user, config.neo4j_password.get_secret_value()),
        connection_timeout=config.neo4j_request_timeout_seconds,
        connection_acquisition_timeout=config.neo4j_request_timeout_seconds,
        max_transaction_retry_time=config.neo4j_request_timeout_seconds,
        max_connection_pool_size=10) as driver:
        service = GraphBuildService(driver, config, chunking, extraction)
        try:
            await service.initialize()
            yield service
        finally:
            service.driver = None


async def get_graph_build_service(request: Request) -> GraphBuildService:
    """从应用生命周期取得服务，不新建连接。"""
    return request.app.state.graph_build_service
