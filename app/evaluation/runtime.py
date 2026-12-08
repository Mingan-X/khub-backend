"""评测专用只读资源：不启动App/MQ/DDL/索引初始化/缓存/邮件。"""
from contextlib import asynccontextmanager
from types import SimpleNamespace
import httpx
from elasticsearch import AsyncElasticsearch
from neo4j import AsyncGraphDatabase
from pymongo import AsyncMongoClient
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from fastapi import HTTPException
from app.core.ai import create_answer_model
from app.core.embedding import create_embedding_service
from app.core.security import TokenCodec
from app.core.permissions import has_any_permission
from app.services.auth import AuthService
from app.pipeline.chunking import ChunkingService
from app.pipeline.vector_index import VectorIndexService
from app.pipeline.chunk_search import ChunkSearchService
from app.pipeline.graph_build import GraphBuildService
from app.repositories.document_content import DocumentContentRepository
from app.services.query_scope import QueryScope
from app.services.rag_access import RagAccessService
from app.services.graph_chat import GraphChatService
from app.services.hybrid_retrieval import HybridRetrievalService
from app.services.reranker import RerankerService
from app.services.ai_chat import RagService
from app.services.ai_stream import StreamChatService
from app.services.web_search import WebSearchService


@asynccontextmanager
async def evaluation_runtime(config, access_token, trace=None):
    """已有真实access token只读认证；token不放入CLI参数、报告或trace。"""
    engine=create_async_engine(config.database_url,echo=False,hide_parameters=True,
        connect_args={'server_settings':{'timezone':'Asia/Shanghai'}})
    sessions=async_sessionmaker(engine,expire_on_commit=False)
    auth=AuthService(sessions,TokenCodec(config),None,None,config.require_email_verification)
    async def reauthenticate():
        actor=await auth.current(access_token)
        if not has_any_permission(actor,('search',)):raise HTTPException(403,'缺少search权限')
        return actor
    try:
        actor=await reauthenticate()
        async with AsyncMongoClient(config.mongo_uri,serverSelectionTimeoutMS=5000) as mongo, \
                AsyncElasticsearch(config.elasticsearch_node,request_timeout=15,max_retries=0) as es, \
                AsyncGraphDatabase.driver(config.neo4j_uri,auth=(config.neo4j_user,config.neo4j_password.get_secret_value()),
                    connection_timeout=5,max_transaction_retry_time=3) as driver, \
                httpx.AsyncClient(trust_env=False,follow_redirects=False,timeout=15) as http, \
                create_answer_model(config) as answer, create_embedding_service(config) as embedding:
            repository=DocumentContentRepository(mongo[config.mongo_db]['document_content'])
            chunking=ChunkingService(config);scope=QueryScope(sessions,config)
            access=RagAccessService(scope,repository,chunking)
            graph=GraphChatService(GraphBuildService(driver,config,chunking,None),access,config)
            retrieval=HybridRetrievalService(scope,embedding,ChunkSearchService(VectorIndexService(es,config),config),
                access,RerankerService(http,config),config)
            rag=RagService(retrieval,answer,config)
            # run_for_eval永远不调用sessions/记忆；缺少该能力比伪造一个“保存成功”更明确。
            service=StreamChatService(None,rag,WebSearchService(http,config),config,graph=graph,trace=trace)
            yield SimpleNamespace(service=service,answer=answer,actor=actor,reauthenticate=reauthenticate,access=access,graph=graph)
    finally:await engine.dispose()


async def check_manifest(dataset, runtime):
    """指定金标必须属于当前可见源及同一正文版本；不在评测时自动变更manifest。"""
    if not dataset.requires_fixture:return
    if dataset.manifest is None:raise ValueError('blocked_fixture: missing manifest')
    from app.services.chat_memory import merge_evidence
    from app.services.rag_access import body_fingerprint
    evidence=merge_evidence(dataset.manifest)
    if not evidence['documents'] and any(c.expected.intent in ('kb','kb_then_web') for c in dataset.cases):
        raise ValueError('blocked_fixture: empty knowledge manifest')
    actor=await runtime.reauthenticate()
    sources={s.id:s for s in await runtime.access.scope.read(actor)}
    for row in evidence['documents']:
        source=sources.get(row['id'])
        if source is None or source.key!=row['key']:raise ValueError('blocked_fixture: source missing or changed')
        body=await runtime.access.repository.get_by_content_id(source.content_id)
        if body_fingerprint(body,row['id'])!=(row['version'],row['digest']):raise ValueError('blocked_fixture: source body changed')
    if evidence.get('graphs') and not await runtime.graph.validate_proofs(evidence['graphs'],sources):
        raise ValueError('blocked_fixture: graph changed')
    manifest_ids={r['id'] for r in evidence['documents']}
    for case in dataset.cases:
        if case.expected.relevant_document_ids and not set(case.expected.relevant_document_ids)<=manifest_ids:
            raise ValueError('blocked_fixture: gold references outside manifest')
        if case.expected.relevant_titles and any(not any(title in sources[i].fields['title'] for i in manifest_ids)
                for title in case.expected.relevant_titles):
            raise ValueError('blocked_fixture: required document titles unavailable')
