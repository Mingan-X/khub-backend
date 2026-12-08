"""V11排序、源文隔离、模型协议/取消、引用和授权回归；真实存储另验收。"""

import asyncio
import copy
import json
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import httpx2
from fastapi import FastAPI, HTTPException
from pydantic import ValidationError, SecretStr
from langchain_core.messages import AIMessage, HumanMessage
from app.api.ai import router
from app.api.auth import get_current_user
from app.core.ai import AnswerModel, create_answer_model
from app.core.config import Settings
from app.core.security import Principal, USER
from app.models.document import Document
from app.pipeline.chunking import ChunkingService
from app.pipeline.types import PipelineDocument
from app.pipeline.chunk_search import RawHit, ChunkSearchService
from app.schemas.ai import RagSearchRequest, ChatRequest, ChunkHit
from app.services.query_scope import QuerySource
from app.services.rag_access import SourceEvidence, VerifiedHit, RagAccessService, body_fingerprint
from app.services.hybrid_retrieval import rrf_fuse, HybridRetrievalService, RetrievalResult
from app.services.reranker import RerankerService
from app.services.ai_chat import RagService, INSUFFICIENT, cited_sources, excerpt, messages


def config(**values):
    return Settings(_env_file=None, mongo_uri="mongodb://localhost", **values)


def actor():
    return Principal(789, "tester", None, (USER,), "sid", permissions=("search",))


def fixture(document_id=123, content="Company policy: verify before rollout."):
    now = datetime(2026, 11, 19, 2, tzinfo=timezone.utc)
    document = Document(id=document_id, title="Policy", content_id="507f1f77bcf86cd799439011", summary=None,
        category_id=None, author_id=789, team_id=None, tags=None, status=1, deleted=False, is_public=True,
        publish_time=now, created_at=now, updated_at=now, view_count=0, like_count=0, comment_count=0)
    source = QuerySource.from_document(document)
    body = {"documentId":str(document_id), "content":content, "version":1, "deleted":False}
    pipeline = PipelineDocument(id=str(document_id), title=document.title, content=content, status=1,
        is_public=True, author_id="789", publish_time=now)
    chunk = ChunkingService(config()).chunk(pipeline)[0]
    evidence = SourceEvidence(source, *body_fingerprint(body, str(document_id)))
    hit = ChunkHit(chunk_id=chunk.chunk_id, document_id=str(document_id), document_title=chunk.document_title,
                   content=chunk.content, heading=chunk.heading, score=4)
    return source, body, chunk, VerifiedHit(hit, evidence)


class Contracts(unittest.TestCase):
    def test_query_types_limits_blank_unknown_fields(self):
        for model, name, limit in ((RagSearchRequest,"query",20), (ChatRequest,"content",10)):
            model(**{name:"test", "topK":limit})
            for values in ({name:" "}, {name:"test", "topK":limit+1}, {name:"test", "topK":True},
                           {name:"test", "sessionId":"fake"}, {name:"x"*2001}):
                with self.assertRaises(ValidationError):model(**values)

    def test_independent_config_no_runtime_key_fallback(self):
        settings=config(embedding_api_key=SecretStr("embedding-test"),kg_api_key=SecretStr("kg-test"))
        self.assertIsNone(settings.ai_chat_api_key)
        self.assertIsNone(settings.rerank_api_key)
        self.assertTrue(settings.rag_rerank_enabled)
        self.assertFalse(RerankerService(object(),settings).configured)

    def test_invalid_native_root_model_and_budgets(self):
        for fields in ({"rerank_base_url":"https://test.invalid/compatible-mode/v1"},
                       {"ai_chat_base_url":"https://key@host"},{"rag_rerank_model":" "},
                       {"rag_hybrid_top_k":51},{"rag_rrf_c":float("nan")},{"rag_request_concurrency":0}):
            with self.assertRaises(ValidationError):config(**fields)

    def test_mongo_int64_version_valid_but_boolean_version_not_valid(self):
        from bson.int64 import Int64
        body=fixture()[1]
        fingerprint=body_fingerprint({**body,"version":Int64(2)},"123")
        self.assertEqual(fingerprint[0],2)
        self.assertIsNone(body_fingerprint({**body,"version":True},"123"))

    def test_citations_subset_dedup_and_unknown_no_fallback(self):
        rows=[fixture()[3],fixture(456)[3]]
        sources=cited_sources("Statement [2]. Again [2].",rows)
        self.assertEqual([(v.index,v.document_id) for v in sources],[(2,"456")])
        self.assertEqual(cited_sources(INSUFFICIENT,rows),[])
        for answer in ("Uncited claim", "Claim [3]", "Claim [0]", "Claim [01]", "Claim ["+"9"*5000+"]"):
            with self.assertRaises(HTTPException) as caught:cited_sources(answer,rows)
            self.assertEqual(caught.exception.status_code,502)

    def test_prompt_uses_full_blocks_and_short_display_excerpt(self):
        row=fixture(content="a"*2000+"😀")[3]
        data=json.loads(messages("question",[row])[1].content.split("\n",1)[1])
        self.assertEqual(data[0]["index"],1)
        self.assertEqual(data[0]["content"], row.hit.content)
        self.assertEqual(messages("question",[row])[-1].content,"用户问题：\nquestion")
        self.assertEqual(excerpt("a"*199+"😀"+"b"),"a"*199+"😀...")

    def test_rrf_rewards_both_channels_and_preserves_raw_scores(self):
        first, second=fixture()[3],fixture(456)[3]
        second=replace(second,hit=second.hit.model_copy(update={"score":3}))
        result=rrf_fuse([first,first,second],[replace(first,hit=first.hit.model_copy(update={"score":.8}))],60)
        self.assertEqual(result[0].hit.chunk_id,first.hit.chunk_id)
        self.assertAlmostEqual(result[0].hit.score,2/61)
        self.assertEqual(result[0].hit.bm25_score,4)
        self.assertEqual(result[0].hit.vector_score,.8)
        self.assertAlmostEqual(result[1].hit.score,1/62)

    def test_rrf_ties_stable_and_invalid_constant(self):
        a,b=fixture()[3],fixture(456)[3]
        self.assertEqual([v.hit.chunk_id for v in rrf_fuse([b,a],[],60)],sorted([a.hit.chunk_id,b.hit.chunk_id]))
        for value in (0,-1,float("inf")):
            with self.assertRaises(ValueError):rrf_fuse([],[],value)


class SearchTests(unittest.IsolatedAsyncioTestCase):
    async def test_both_channels_prefilter_and_do_not_return_vectors(self):
        source,_,chunk,_=fixture()
        client=SimpleNamespace(search=AsyncMock(return_value={"hits":{"hits":[{
            "_id":chunk.chunk_id,"_score":1,"_source":chunk.model_dump(mode="json",exclude={"embedding"})}]}}))
        vector=SimpleNamespace(index="test",_client=lambda:client)
        service=ChunkSearchService(vector,config())
        result=await service.search("policy",(1.0,)+(0.0,)*1023,[source])
        self.assertEqual(len(result[0]),1);self.assertEqual(len(result[1]),1)
        kwargs=[call.kwargs for call in client.search.await_args_list]
        keyword=next(value for value in kwargs if "knn" not in value)
        semantic=next(value for value in kwargs if "knn" in value)
        self.assertEqual(semantic["knn"]["filter"],keyword["query"]["bool"]["filter"][0])
        self.assertNotIn("embedding",semantic["source_includes"])
        self.assertFalse(semantic["allow_partial_search_results"])

    async def test_disabled_partial_and_invalid_response_are_503(self):
        client=SimpleNamespace(search=AsyncMock())
        service=ChunkSearchService(SimpleNamespace(index="test",_client=lambda:client),config())
        for result in ({"timed_out":True},{"_shards":{"failed":1}}, {"hits":{"hits":[{"_id":"bad","_source":{}}]}}):
            client.search.return_value=result
            with self.assertRaises(HTTPException) as caught:await service.search("x",None,[fixture()[0]])
            self.assertEqual(caught.exception.status_code,503)
        client.search.side_effect=RuntimeError("private SDK body")
        with self.assertRaises(HTTPException) as caught:await service.search("x",None,[])
        self.assertNotIn("private",caught.exception.detail)


class AccessTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.source,self.body,self.chunk,self.row=fixture()
        self.scope=SimpleNamespace(read=AsyncMock(return_value=[self.source]))
        self.repo=SimpleNamespace(get_by_content_id=AsyncMock(return_value=self.body))
        self.access=RagAccessService(self.scope,self.repo,ChunkingService(config()))

    async def test_current_blocks_share_evidence_and_source_read(self):
        raw=RawHit(self.chunk,3)
        channels,stale=await self.access.verify(([raw],[raw]),[self.source])
        self.assertEqual(stale,0)
        self.assertEqual(channels[0][0].evidence,channels[1][0].evidence)
        self.repo.get_by_content_id.assert_awaited_once_with(self.source.content_id)

    async def test_old_content_visibility_metadata_missing_source_are_excluded(self):
        variants=[self.chunk.model_copy(update={"content":"old private text"}),self.chunk.model_copy(update={"is_public":False}),
                  self.chunk.model_copy(update={"author_id":"456"}),self.chunk.model_copy(update={"document_title":"Old"})]
        channels,stale=await self.access.verify(([RawHit(v,1) for v in variants],[]),[self.source])
        self.assertEqual(channels,[[],[]]);self.assertEqual(stale,4)
        self.repo.get_by_content_id.return_value=None
        with self.assertLogs(level="WARNING"):
            channels,stale=await self.access.verify(([RawHit(self.chunk,1)],[]),[self.source])
        self.assertEqual(channels,[[],[]]);self.assertEqual(stale,1)

    async def test_body_version_change_or_archive_before_model_409(self):
        self.repo.get_by_content_id.return_value={**self.body,"version":2}
        with self.assertRaises(HTTPException) as caught:
            await self.access.revalidate(actor(),AsyncMock(return_value=actor()),[self.row])
        self.assertEqual(caught.exception.status_code,409)
        self.scope.read.return_value=[]
        with self.assertRaises(HTTPException):await self.access.revalidate(actor(),AsyncMock(return_value=actor()),[self.row])

    async def test_current_session_revocation_propagates_401(self):
        with self.assertRaises(HTTPException) as caught:
            await self.access.revalidate(actor(),AsyncMock(side_effect=HTTPException(401,"revoked")),[self.row])
        self.assertEqual(caught.exception.status_code,401)


class RerankerTests(unittest.IsolatedAsyncioTestCase):
    def settings(self):
        return config(rerank_api_key=SecretStr("rerank-test-key"),rerank_base_url="https://rank.test")

    async def test_native_protocol_rank_indices_and_raw_scores(self):
        received=[]
        async def handler(request):
            received.append(request)
            return httpx.Response(200,json={"output":{"results":[{"index":1,"relevance_score":.8},{"index":0,"relevance_score":.2}]},"usage":{"total_tokens":10}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            service=RerankerService(client,self.settings())
            rows=[fixture()[3],fixture(456)[3]]
            result,state=await service.rerank("policy",rows,2)
            self.assertEqual(state,"applied");self.assertEqual(result[0].hit.document_id,"456")
            self.assertEqual(result[0].hit.score,.8);self.assertEqual(result[0].evidence,rows[1].evidence)
            data=json.loads(received[0].content)
            self.assertEqual(data["model"],"qwen3-rerank")
            self.assertFalse(data["parameters"]["return_documents"])
            self.assertEqual(received[0].headers["Authorization"],"Bearer rerank-test-key")
            self.assertEqual(service.last_usage,{"total_tokens":10})

    async def test_bad_boolean_all_out_of_range_nonfinite_empty_fallback(self):
        rows=[fixture()[3],fixture(456)[3]]
        variants=[[{"index":True,"relevance_score":.8}],[{"index":2,"relevance_score":.8}],
            [{"index":0,"relevance_score":float("nan")}],[]]
        for result in variants:
            async def handler(request):return httpx.Response(200,content=json.dumps({"output":{"results":result}}).encode())
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                service=RerankerService(client,self.settings())
                with self.assertLogs(level="WARNING"):
                    ranked,state=await service.rerank("q",rows,2)
                self.assertEqual((ranked,state),(rows,"fallback"));self.assertEqual(service.failures,1)

    async def test_disabled_or_missing_key_sends_nothing(self):
        client=SimpleNamespace(post=AsyncMock())
        for settings,state in ((config(rag_rerank_enabled=False),"disabled"),(config(),"not-configured")):
            result,actual=await RerankerService(client,settings).rerank("q",[fixture()[3]],1)
            self.assertEqual(actual,state);self.assertEqual(len(result),1)
        client.post.assert_not_awaited()

    async def test_cancel_during_http_does_not_convert_to_successful_fallback(self):
        entered=asyncio.Event()
        async def handler(request):entered.set();await asyncio.Event().wait()
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            service=RerankerService(client,self.settings())
            task=asyncio.create_task(service.rerank("q",[fixture()[3]],1))
            await asyncio.wait_for(entered.wait(),2);task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
            self.assertEqual(service.failures,0)


class ModelTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_chat_sdk_independent_key_budget_path_and_release(self):
        received=[]
        async def handler(request):
            received.append(request)
            return httpx2.Response(200,json={"id":"test","object":"chat.completion","created":1,"model":"test-answer",
                "choices":[{"index":0,"message":{"role":"assistant","content":"Answer [1]."},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}})
        settings=config(ai_chat_api_key=SecretStr("answer-test-key"),ai_chat_base_url="https://answer.test/v1",ai_chat_model="test-answer",kg_api_key=SecretStr("other-key"))
        async with create_answer_model(settings,transport=httpx2.MockTransport(handler)) as service:
            self.assertEqual(await service.answer([HumanMessage(content="test")]),"Answer [1].")
        self.assertIsNone(service.model)
        self.assertTrue(received[0].url.path.endswith("/chat/completions"))
        self.assertEqual(received[0].headers["Authorization"],"Bearer answer-test-key")
        data=json.loads(received[0].content)
        self.assertEqual(data["model"],"test-answer")
        self.assertEqual(data.get("max_completion_tokens",data.get("max_tokens")),2048)
        self.assertNotIn("enable_thinking",data)

    async def test_missing_answer_config_does_not_borrow_kg_key(self):
        async with create_answer_model(config(kg_api_key=SecretStr("kg-only"))) as service:
            self.assertFalse(service.configured)
            with self.assertRaises(HTTPException) as caught:await service.answer([])
            self.assertEqual(caught.exception.status_code,503)

    async def test_model_error_not_raw_json_and_no_sdk_retries(self):
        requests=0
        async def handler(request):
            nonlocal requests
            requests+=1
            return httpx2.Response(503,json={"error":{"message":"secret SDK body","type":"server_error"}})
        settings=config(ai_chat_api_key=SecretStr("answer-test-key"),ai_chat_base_url="https://answer.test/v1",ai_chat_model="test-answer")
        async with create_answer_model(settings,transport=httpx2.MockTransport(handler)) as service:
            with self.assertRaises(HTTPException) as caught:await service.answer([HumanMessage(content="test")])
            self.assertEqual(caught.exception.status_code,502);self.assertNotIn("secret",caught.exception.detail)
        self.assertEqual(requests,1)

    async def test_text_blocks_only_and_invalid_content_fails(self):
        model=SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content=[{"type":"text","text":"Answer [1]."}])))
        self.assertEqual(await AnswerModel(model).answer([]),"Answer [1].")
        model.ainvoke.return_value=SimpleNamespace(content={"secret":"value"})
        with self.assertRaises(HTTPException):await AnswerModel(model).answer([])

    async def test_truncated_or_tool_response_is_not_presented_as_complete_answer(self):
        model=SimpleNamespace(ainvoke=AsyncMock())
        for reason in ("length","content_filter","tool_calls"):
            model.ainvoke.return_value=AIMessage(content="Partial answer [1].",response_metadata={"finish_reason":reason})
            with self.assertLogs(level="WARNING"),self.assertRaises(HTTPException) as caught:
                await AnswerModel(model).answer([])
            self.assertEqual(caught.exception.status_code,502)


class OrchestrationTests(unittest.IsolatedAsyncioTestCase):
    def build(self):
        source,body,chunk,row=fixture()
        scope=SimpleNamespace(read=AsyncMock(return_value=[source]))
        repo=SimpleNamespace(get_by_content_id=AsyncMock(return_value=body))
        access=RagAccessService(scope,repo,ChunkingService(config()))
        embed=SimpleNamespace(embed=AsyncMock(return_value=(1.0,)+(0.0,)*1023))
        search=SimpleNamespace(search=AsyncMock(return_value=([RawHit(chunk,3)],[RawHit(chunk,.8)])))
        rank=SimpleNamespace(rerank=AsyncMock(side_effect=lambda query,rows,n:
            ([replace(row,hit=row.hit.model_copy(update={"score":.8})) for row in rows[:n]],"applied")))
        retrieval=HybridRetrievalService(scope,embed,search,access,rank,config())
        answer=SimpleNamespace(answer=AsyncMock(return_value="Answer [1]."))
        return RagService(retrieval,answer,config()),repo,embed,rank,answer,body

    async def test_embedding_failure_uses_keyword_and_retains_explicit_mode(self):
        service,_,embed,_,_,_=self.build()
        embed.embed.side_effect=RuntimeError("private")
        with self.assertLogs(level="WARNING"):
            rows,result=await service.run("q",1,actor(),AsyncMock(return_value=actor()))
        self.assertEqual(result.mode,"keyword");self.assertEqual(len(rows),1)

    async def test_body_change_before_rerank_sends_no_external_text(self):
        service,repo,_,rank,answer,body=self.build()
        repo.get_by_content_id.side_effect=[body,{**body,"version":2}]
        with self.assertRaises(HTTPException) as caught:await service.run("q",1,actor(),AsyncMock(return_value=actor()),chat=True)
        self.assertEqual(caught.exception.status_code,409)
        rank.rerank.assert_not_awaited();answer.answer.assert_not_awaited()

    async def test_change_during_answer_discards_already_computed_response(self):
        service,repo,_,_,answer,body=self.build()
        async def changed(messages):repo.get_by_content_id.return_value={**body,"version":2};return "Answer [1]."
        answer.answer.side_effect=changed
        with self.assertRaises(HTTPException) as caught:await service.run("q",1,actor(),AsyncMock(return_value=actor()),chat=True)
        self.assertEqual(caught.exception.status_code,409)

    async def test_empty_scope_no_embedding_or_answer_call(self):
        service,_,embed,_,answer,_=self.build()
        service.retrieval.scope.read.return_value=[]
        service.retrieval.search.search.return_value=([],[])
        result,_=await service.run("q",1,actor(),AsyncMock(return_value=actor()),chat=True)
        self.assertEqual(result.sources,[])
        embed.embed.assert_not_awaited();answer.answer.assert_not_awaited()

    async def test_cancel_releases_request_slot(self):
        entered=asyncio.Event()
        async def blocked(*args):entered.set();await asyncio.Event().wait()
        retrieval=SimpleNamespace(retrieve=AsyncMock(side_effect=blocked))
        service=RagService(retrieval,None,config(rag_request_concurrency=1))
        task=asyncio.create_task(service.run("q",1,actor(),AsyncMock(return_value=actor())))
        await asyncio.wait_for(entered.wait(),2);task.cancel()
        with self.assertRaises(asyncio.CancelledError):await task
        retrieval.retrieve.side_effect=None;retrieval.retrieve.return_value=RetrievalResult([],"keyword","no-candidates",0)
        result,_=await asyncio.wait_for(service.run("q",1,actor(),AsyncMock(return_value=actor())),2)
        self.assertEqual(result,[])


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_search_permission_required_before_models(self):
        app=FastAPI();app.include_router(router)
        app.dependency_overrides[get_current_user]=lambda:replace(actor(),permissions=())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as api:
            for path,body in (("/rag/search",{"query":"q"}),("/ai/chat",{"content":"q"})):
                self.assertEqual((await api.post(path,json=body)).status_code,403)
