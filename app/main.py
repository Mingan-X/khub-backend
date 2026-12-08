import asyncio
from app.storage.s3 import S3Storage

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pymongo import AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

from app.core.config import settings
from app.core.cors import configure_cors
from app.core.db import get_db, engine, SessionLocal
from app.core.mongo import get_mongo_db

from app.repositories.document_content import DocumentContentRepository
from app.api.documents import router as documents_router
from app.api.query import router as query_router
from app.services.query_scope import QueryScope, AuthorizedQueryService
from app.services.graph_query import GraphQueryService
from app.api.ai import router as ai_router
from app.core.ai import create_answer_model
from app.pipeline.chunk_search import ChunkSearchService
from app.services.rag_access import RagAccessService
from app.services.graph_chat import GraphChatService
from app.observability.tracing import TraceService
from app.services.reranker import RerankerService
from app.services.hybrid_retrieval import HybridRetrievalService
from app.services.ai_chat import RagService
from app.services.chat_session import ChatSessionService, SessionChatService
from app.services.ai_stream import StreamChatService
from app.services.web_search import WebSearchService
from app.services.visibility import VisibilityService
from app.services.chat_memory import ChatMemory, ShortMemory
from app.services.long_memory import LongMemory, Mem0Client

import httpx
from app.parsers.mineru import MineruClient
from app.mq.rabbitmq import RabbitMQ, RabbitMQError
from app.core.embedding import create_embedding_service
from app.core.extraction import create_extraction_service
from app.core.neo4j import create_graph_build_service, get_graph_build_service
from app.pipeline.graph_build import GraphBuildService, GraphBuildError
from app.core.elasticsearch import (
    create_vector_index_service, get_vector_index_service,
    create_search_index_service, get_search_index_service,
)
from app.pipeline.search_index import SearchIndexError, SearchIndexService
from app.pipeline.vector_index import VectorIndexError, VectorIndexService
from app.pipeline.chunking import ChunkingService
from app.pipeline.orchestrator import PipelineOrchestrator
from app.mq.document_pipeline import DocumentPipelineConsumer
from app.api.auth import router as auth_router, public, default_auth_guard, admin_user
from app.core.security import PasswordService, TokenCodec
from app.services.auth import AuthService
from sqlalchemy.exc import SQLAlchemyError
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError

@asynccontextmanager
async def business_lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """准备共享 Mongo、S3、HTTP、Embedding、ES、RabbitMQ 服务并释放资源。"""
    try:
        async with AsyncMongoClient(
            settings.mongo_uri,
            serverSelectionTimeoutMS=5000,
        ) as client:
            database = client[settings.mongo_db]
            await database.command("ping")

            repository = DocumentContentRepository(
                database["document_content"],
            )
            await repository.ensure_indexes()

            storage = await asyncio.to_thread(S3Storage, settings)
            try:
                await storage.ensure_bucket()

                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(30.0, connect=5.0), # 设置超时时间
                    follow_redirects=False, # 不跟随重定向
                    trust_env=False, # 不信任环境中的代理设置
                ) as http:
                    async with create_embedding_service(settings) as embedding_service:
                        async with (
                            create_vector_index_service(settings) as vector_index_service,
                            create_search_index_service(vector_index_service, settings) as search_index_service,
                            create_extraction_service(settings) as extraction_service,
                            create_graph_build_service(settings, extraction_service) as graph_build_service,
                            create_answer_model(settings) as answer_model,
                        ):
                            rabbitmq = RabbitMQ(settings)
                            consumer = None
                            try:
                                await rabbitmq.start()
                                app.state.mongo_db = database
                                app.state.document_content_repository = repository
                                app.state.object_storage = storage
                                app.state.mineru_client = MineruClient(settings, http)
                                app.state.rabbitmq = rabbitmq
                                app.state.embedding_service = embedding_service
                                app.state.vector_index_service = vector_index_service
                                app.state.search_index_service = search_index_service
                                app.state.extraction_service = extraction_service
                                app.state.graph_build_service = graph_build_service
                                app.state.authorized_query_service = AuthorizedQueryService(
                                    QueryScope(SessionLocal, settings), search_index_service,
                                    GraphQueryService(graph_build_service, settings))
                                orchestrator = PipelineOrchestrator(
                                    SessionLocal, repository, ChunkingService(settings),
                                    embedding_service, vector_index_service, search_index_service,
                                    graph_build_service,
                                )
                                app.state.pipeline_orchestrator = orchestrator
                                app.state.visibility_service = VisibilityService(SessionLocal, repository, ChunkingService(settings),
                                    vector_index_service, search_index_service, graph_build_service, settings)
                                query_scope = QueryScope(SessionLocal, settings)
                                reranker = RerankerService(http, settings)
                                access = RagAccessService(query_scope, repository, ChunkingService(settings))
                                graph_chat = GraphChatService(graph_build_service, access, settings)
                                app.state.graph_chat_service = graph_chat
                                retrieval = HybridRetrievalService(query_scope, embedding_service,
                                    ChunkSearchService(vector_index_service, settings), access, reranker, settings)
                                app.state.rag_service = RagService(retrieval, answer_model, settings)
                                app.state.chat_session_service = ChatSessionService(SessionLocal)
                                long_memory = LongMemory(SessionLocal, Mem0Client(http, settings), settings)
                                memory = ChatMemory(ShortMemory(SessionLocal, app.state.challenges.client, settings),
                                    access, answer_model, settings, long_memory, graph_chat)
                                long_memory.memory = memory
                                app.state.chat_memory = memory
                                app.state.chat_session_service.memory = memory
                                app.state.web_search_service = WebSearchService(http, settings)
                                app.state.session_chat_service = SessionChatService(app.state.chat_session_service,
                                    app.state.rag_service, memory, app.state.web_search_service, graph_chat, app.state.trace_service)
                                app.state.stream_chat_service = StreamChatService(app.state.chat_session_service,
                                    app.state.rag_service, app.state.web_search_service, settings, memory, graph_chat, app.state.trace_service)
                                if settings.rag_pipeline_enabled or settings.search_pipeline_enabled or settings.kg_pipeline_enabled:
                                    if not settings.rabbitmq_enabled:
                                        raise RuntimeError("启用索引管线需要 RabbitMQ 可用")
                                    if (settings.rag_pipeline_enabled or settings.search_pipeline_enabled) and vector_index_service.client is None:
                                        raise RuntimeError("启用 RAG/Search 管线需要 ES 可用")
                                    if settings.rag_pipeline_enabled and not embedding_service.configured:
                                        raise RuntimeError("启用RAG管线需要Embedding配置可用")
                                    if settings.kg_pipeline_enabled and (graph_build_service.driver is None or not extraction_service.configured):
                                        raise RuntimeError("启用 KG 管线需要 Neo4j 和抽取模型配置可用")
                                    consumer = DocumentPipelineConsumer(rabbitmq, orchestrator)
                                    await consumer.start(rag=settings.rag_pipeline_enabled, search=settings.search_pipeline_enabled,
                                                         kg=settings.kg_pipeline_enabled)
                                app.state.pipeline_consumer = consumer
                                yield
                            finally:
                                if hasattr(app.state, "chat_memory"):
                                    await app.state.chat_memory.long.close()
                                if hasattr(app.state, "rag_service"):
                                    app.state.rag_service.retrieval.reranker.client = None
                                if hasattr(app.state, "web_search_service"):
                                    app.state.web_search_service.client = None
                                try:
                                    if consumer is not None:
                                        await consumer.stop()
                                finally:
                                    await rabbitmq.close()
            finally:
                await storage.close()
    finally:
        await engine.dispose()

from app.core.auth_resources import auth_resources
from app.api.users import users as users_router, roles as roles_router
from app.api.rbac import permissions as permissions_router, teams as teams_router, my_teams as my_teams_router, bindings as permission_bindings_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    from app.scripts.migrate_v21 import verify_schema
    async with engine.connect() as conn: await conn.run_sync(verify_schema)
    app.state.trace_service = TraceService(settings)
    try:
        async with auth_resources(app), business_lifespan(app):
            yield
    finally:
        await app.state.trace_service.close()


app = FastAPI(title="Knowledge Hub Backend", lifespan=lifespan,
              dependencies=[Depends(default_auth_guard)])
from app.api.collaboration import router as collaboration_router
app.include_router(collaboration_router)
app.include_router(documents_router)
app.include_router(query_router)
app.include_router(ai_router)
app.include_router(auth_router)
app.include_router(users_router)
app.include_router(roles_router)
app.include_router(permissions_router)
app.include_router(my_teams_router)
app.include_router(teams_router)
app.include_router(permission_bindings_router)


@app.middleware("http")
async def auth_no_store(request, call_next):
    response = await call_next(request)
    if request.url.path.startswith(("/shares/", "/documents/", "/notifications", "/favorites")):
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
    if request.url.path.startswith(("/auth/", "/users", "/roles", "/permissions", "/teams", "/search", "/graph", "/rag/", "/ai/")):
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
    return response


configure_cors(app, settings)


@app.get("/health/redis", dependencies=[Depends(admin_user)])
async def redis_health():
    return await app.state.challenges.check()


@app.get("/health/mail", dependencies=[Depends(admin_user)])
async def mail_health():
    return await app.state.mailer.check()


@app.exception_handler(RequestValidationError)
async def invalid_request(request, exc):
    """校验错误保留定位信息，去除敏感原始输入和上下文。"""
    return JSONResponse(status_code=422, content={"detail": [
        {key: row[key] for key in ("type", "loc", "msg") if key in row} for row in exc.errors()]})


@app.exception_handler(SQLAlchemyError)
async def database_unavailable(request, exc):
    """驱动/约束错误不回显 SQL、哈希或连接凭据；已处理的重名冲突仍409。"""
    return JSONResponse(status_code=503, content={"detail": "数据库操作暂时不可用"})


@app.get("/health")
@public
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/db", dependencies=[Depends(admin_user)])
async def health_db(db: AsyncSession = Depends(get_db)) -> dict[str, str]:
    result = await db.execute(text("SELECT current_database()"))
    return {"database": "ok", "name": str(result.scalar_one())}


@app.get("/health/mq", dependencies=[Depends(admin_user)])
async def health_mq() -> dict[str, str]:
    """检查 broker 主队列；不投递消息或触发索引。"""
    try:
        return await app.state.rabbitmq.check(include_search=True, include_kg=settings.kg_pipeline_enabled)
    except RabbitMQError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None

@app.get("/health/mongo", dependencies=[Depends(admin_user)])
async def health_mongo(
    database: AsyncDatabase = Depends(get_mongo_db),
) -> dict[str, str]:
    """实际ping Mongo数据库，确认应用连接可用。

    成功返回200；运行期间连接不可用时返回503。
    不创建集合或正文记录。
    """
    try:
        await database.command("ping")
    except PyMongoError as exc:
        raise HTTPException(
            status_code=503,
            detail="MongoDB unavailable",
        ) from exc

    return {
        "database": "ok",
        "name": database.name,
    }


@app.get("/health/es", dependencies=[Depends(admin_user)])
async def health_es(
    service: VectorIndexService = Depends(get_vector_index_service),
    search: SearchIndexService = Depends(get_search_index_service),
) -> dict:
    """实际检查 ES 两套索引；保留原块健康字段，增加 Search 状态。"""
    try:
        result = await service.check()
        result["search"] = await search.check()
        return result
    except (VectorIndexError, SearchIndexError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None


@app.get("/health/pipeline", dependencies=[Depends(admin_user)])
async def health_pipeline() -> dict:
    """检查消费者与MQ连接，返回本进程计数，不持久化任务状态。"""
    consumer = app.state.pipeline_consumer
    if consumer is None:
        return {"status": "disabled"}
    try:
        await app.state.rabbitmq.check(include_search=True, include_kg=settings.kg_pipeline_enabled)
    except RabbitMQError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
    status = consumer.status()
    if (status["status"] != "running"
            or settings.rag_pipeline_enabled and status["rag_status"] != "running"
            or settings.search_pipeline_enabled and status["search_status"] != "running"
            or settings.kg_pipeline_enabled and status["kg_status"] != "running"):
        raise HTTPException(status_code=503, detail="已启用的索引消费者未运行")
    return status


@app.get("/health/neo4j", dependencies=[Depends(admin_user)])
async def health_neo4j(service: GraphBuildService = Depends(get_graph_build_service)) -> dict:
    """实际图数据库健康检查；不返回正文、秘密或触发建图。"""
    try:
        return await service.check()
    except GraphBuildError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
