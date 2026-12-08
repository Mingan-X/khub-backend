"""实际LangChain Agent/ChatOpenAI+受控HTTP；真实供应商和PG另报告。"""

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
import httpx
import httpx2
from pydantic import SecretStr, ValidationError
from fastapi import HTTPException
from app.core.ai import create_answer_model
from app.core.stream_response import ChatStreamingResponse
from app.schemas.chat_stream import ChatStreamRequest
from app.services.ai_stream import StreamChatService, final_sources, packet, reasoning_content
from app.services.web_search import WebSearchService, public_url
from app.services.reranker import RerankerService
from app.services.hybrid_retrieval import RetrievalResult, HybridRetrievalService
from test_v11 import config, actor, fixture


def payload(**extra):
    return ChatStreamRequest(messages=[{"id":"u1","role":"user","parts":[{"type":"text","text":"测试问题"}]}], **extra)


def decode(chunks):
    return [json.loads(part[6:]) for part in chunks if part.startswith("data: {")]


def completion(deltas, reason="stop"):
    events=[]
    for delta in deltas:
        events.append({"id":"chat-test","object":"chat.completion.chunk","created":1,"model":"test",
            "choices":[{"index":0,"delta":delta,"finish_reason":None}]})
    events.append({"id":"chat-test","object":"chat.completion.chunk","created":1,"model":"test",
        "choices":[{"index":0,"delta":{},"finish_reason":reason}]})
    return ("".join("data: "+json.dumps(item,ensure_ascii=False)+"\n\n" for item in events)+"data: [DONE]\n\n").encode()


class Contracts(unittest.TestCase):
    def test_reasoning_summary_and_unknown_blocks(self):
        from langchain_core.messages import AIMessageChunk
        self.assertEqual(reasoning_content(AIMessageChunk(content=[{"type":"reasoning","summary":[{"type":"summary_text","text":"摘要"}]}])),("摘要","summary"))
        self.assertEqual(reasoning_content(AIMessageChunk(content=[{"type":"reasoning","encrypted_content":"private"}])),("","reasoning"))

    def test_only_current_user_and_strict_limits(self):
        self.assertEqual(payload().question,"测试问题")
        for change in ({"role":"assistant"},{"parts":[{"type":"file","text":"x"}]},{"parts":[{"type":"text","text":" "}]}):
            data=payload().model_dump(by_alias=True);data["messages"][0].update(change)
            with self.assertRaises(ValidationError):ChatStreamRequest.model_validate(data)
        for data in ({"messages":[]},{"messages":payload().model_dump()["messages"]*2},{"topK":True},{"sessionId":"01"},{"trigger":"regenerate-message"}):
            args=payload().model_dump(by_alias=True);args.update(data)
            with self.assertRaises(ValidationError):ChatStreamRequest.model_validate(args)

    def test_sse_newline_unicode_and_sources(self):
        self.assertEqual(json.loads(packet("text-delta",id="x",delta="中\n文😀")[6:])["delta"],"中\n文😀")
        self.assertIsNone(public_url("javascript:alert(1)"));self.assertIsNone(public_url("https://127.0.0.1/a"))
        self.assertIsNone(public_url("https://user:pass@example.com"))
        row=fixture()[3]
        self.assertEqual(len(final_sources("答案[1]",[row],[])),1)
        with self.assertRaises(HTTPException):final_sources("答案[9]",[row],[])
        with self.assertRaises(HTTPException):final_sources("[网页](https://evil.example/x)",[],[{"url":"https://docs.python.org/3/"}])


class RerankParity(unittest.IsolatedAsyncioTestCase):
    async def run_body(self,body):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:httpx.Response(200,json=body))) as client:
            return await RerankerService(client,config(rerank_api_key=SecretStr("test-key"))).rerank("q",[fixture()[3],fixture(456)[3]],2)

    async def test_both_shapes_nested_precedence_and_supplier_order(self):
        rows=[{"index":1,"relevance_score":.5},{"index":0,"relevance_score":.9}]
        for body in ({"results":rows},{"output":{"results":rows}},{"output":None,"results":rows}):
            result,state=await self.run_body(body)
            self.assertEqual(state,"applied");self.assertEqual([r.hit.document_id for r in result],["456","123"])
        with self.assertLogs(level="WARNING"):
            result,state=await self.run_body({"output":{"results":[]},"results":rows})
        self.assertEqual(state,"fallback")

    async def test_out_of_range_filtered_duplicates_preserved(self):
        rows=[{"index":-1,"relevance_score":.9},{"index":1,"relevance_score":.5},{"index":99,"relevance_score":.9},{"index":1,"relevance_score":.6}]
        result,state=await self.run_body({"results":rows})
        self.assertEqual(state,"applied");self.assertEqual([r.hit.score for r in result],[.5,.6])

    async def test_full_rerank_then_threshold_no_rrf_backfill(self):
        rows=[fixture()[3],fixture(456)[3]]
        rows=[SimpleNamespace(hit=r.hit.model_copy(update={"score":s}),evidence=r.evidence) for r,s in zip(rows,[.4,.39])]
        rank=SimpleNamespace(rerank=AsyncMock(return_value=(rows,"applied")))
        access=SimpleNamespace(verify=AsyncMock(return_value=([rows,[]],0)),revalidate=AsyncMock())
        service=HybridRetrievalService(SimpleNamespace(read=AsyncMock(return_value=[1])),SimpleNamespace(embed=AsyncMock(return_value=[1.])),
            SimpleNamespace(search=AsyncMock(return_value=[])),access,rank,config())
        # Use real VerifiedHit dataclass for RRF; score override belongs to rerank output.
        access.verify.return_value=([fixture()[3],fixture(456)[3]],[]),0
        result=await service.retrieve("q",1,actor(),AsyncMock())
        self.assertEqual(len(result.hits),1);self.assertEqual(rank.rerank.await_args.args[2],2)
        rank.rerank.return_value=([rows[1]],"applied")
        self.assertEqual((await service.retrieve("q",1,actor(),AsyncMock())).hits,[])
        rank.rerank.return_value=([rows[1]],"fallback")
        self.assertEqual(len((await service.retrieve("q",1,actor(),AsyncMock())).hits),1)


class AgentTests(unittest.IsolatedAsyncioTestCase):
    async def run_agent(self, responses, *, web=False, empty=False, append_error=None):
        requests=[];web_requests=[];index=0; preamble=0
        async def handler(request):
            nonlocal index, preamble
            body=json.loads(request.content)
            system=body['messages'][0]['content']
            # V17前置意图/切题评估不属于本组原V14回答/联网场景。
            if 'standalone_query' in system:
                value={'intent':'web' if web else 'kb','standalone_query':'测试问题','public_query':'Python 文档'}
            elif '"relevant"' in system:
                value={'relevant':True,'reason':'切题'}
            elif '"query"' in system and '上次检索' in system:
                value={'query':'测试问题'}
            else:
                if not web and preamble < (2 if empty else 1):
                    name='retrieve_knowledge' if preamble==0 else 'rewrite_query'
                    args='{"query":"测试问题"}' if preamble==0 else '{}'
                    preamble+=1
                    response=completion([{'role':'assistant','tool_calls':[{'index':0,'id':'pre'+str(preamble),'type':'function','function':{'name':name,'arguments':args}}]}],'tool_calls')
                else:
                    requests.append(body)
                    response=responses[min(index,len(responses)-1)] if responses else completion([{'content':'现有资料不足以回答这个问题。'}])
                    index+=1
                return httpx2.Response(200,content=response,headers={'content-type':'text/event-stream'})
            return httpx2.Response(200,json={'id':'pre','object':'chat.completion','created':1,'model':'test',
                'choices':[{'index':0,'message':{'role':'assistant','content':json.dumps(value,ensure_ascii=False)},'finish_reason':'stop'}]})
        async def search(request):
            web_requests.append(json.loads(request.content))
            return httpx.Response(200,json={"code":200,"data":{"webPages":{"value":[{"name":"Python docs","url":"https://docs.python.org/3/","summary":"官方文档"}]}}})
        cfg=config(ai_chat_api_key=SecretStr("answer-test-key"),ai_chat_base_url="https://answer.test/v1",ai_chat_model="test",
            bocha_api_key=SecretStr("web-test-key"),web_search_enabled=web)
        sessions=SimpleNamespace(preflight=AsyncMock(),append_turn=AsyncMock(side_effect=append_error))
        if append_error is None:
            async def save(a,s,q,result):return result.model_copy(update={"session_id":"123"})
            sessions.append_turn.side_effect=save
        access=SimpleNamespace(revalidate=AsyncMock())
        retrieval=SimpleNamespace(access=access,retrieve=AsyncMock(return_value=RetrievalResult([] if empty else [fixture()[3]],"hybrid","applied",0)))
        async with httpx.AsyncClient(transport=httpx.MockTransport(search)) as client, create_answer_model(cfg,transport=httpx2.MockTransport(handler)) as model:
            rag=SimpleNamespace(slots=asyncio.Semaphore(1),retrieval=retrieval,answer=model)
            service=StreamChatService(sessions,rag,WebSearchService(client,cfg),cfg)
            events=decode([part async for part in service.events(payload(),actor(),AsyncMock(return_value=actor()))])
        return events,sessions,requests,web_requests

    async def test_real_sdk_stream_reasoning_and_commit_before_finish(self):
        events,sessions,requests,_=await self.run_agent([completion([{"role":"assistant","reasoning_content":"思考片段"},{"content":"答案"},{"content":"[1]"}])])
        self.assertIn("reasoning-delta",[e["type"] for e in events]);self.assertEqual(events[-1]["type"],"finish")
        self.assertEqual(sessions.append_turn.await_count,1)
        self.assertEqual(sessions.append_turn.await_args.args[3].answer,"答案[1]")
        self.assertTrue(requests[0]["stream"]);self.assertNotIn("enable_thinking",requests[0])
        self.assertTrue(any(m.get("role")=="tool" for m in requests[0]["messages"]))

    async def test_tool_call_then_answer_and_reasoning_roundtrip(self):
        first=completion([{"role":"assistant","reasoning_content":"需要搜索"},{"tool_calls":[{"index":0,"id":"call_one","type":"function","function":{"name":"web_search","arguments":'{"query":"Python 官方文档","count":1}'}}]}],"tool_calls")
        last=completion([{"role":"assistant","content":"请参考[Python文档](https://docs.python.org/3/)"}])
        events,sessions,requests,search=await self.run_agent([first,last],web=True,empty=True)
        self.assertEqual(events[-1]["type"],"finish",events)
        self.assertEqual(len(requests),2);self.assertEqual(len(search),1)
        self.assertTrue(any(m.get("reasoning_content")=="需要搜索" for m in requests[1]["messages"]))
        self.assertIn("tool-output-available",[e["type"] for e in events]);self.assertEqual(sessions.append_turn.await_count,1)

    async def test_no_reasoning_absent_block_and_empty_v17_loop(self):
        events,_,_,_=await self.run_agent([completion([{"role":"assistant","content":"答案[1]"}])])
        self.assertNotIn("reasoning-start",[e["type"] for e in events])
        events,sessions,requests,_=await self.run_agent([],empty=True)
        self.assertEqual(len(requests),1);self.assertEqual(events[-1]["type"],"finish")

    async def test_truncation_invalid_citations_save_error_never_finish(self):
        for response in (completion([{"content":"答案[1]"}],"length"),completion([{"content":"答案[9]"}])):
            events,sessions,_,_=await self.run_agent([response])
            self.assertNotIn("finish",[e["type"] for e in events]);sessions.append_turn.assert_not_awaited()
        events,_,_,_=await self.run_agent([completion([{"content":"答案[1]"}])],append_error=RuntimeError("private database detail"))
        self.assertNotIn("finish",[e["type"] for e in events]);self.assertNotIn("private",json.dumps(events))

    async def test_repeated_tool_call_limited_without_second_http(self):
        response=completion([{"role":"assistant","tool_calls":[{"index":0,"id":"call_one","type":"function","function":{"name":"web_search","arguments":'{"query":"Python"}'}}]}],"tool_calls")
        events,sessions,requests,search=await self.run_agent([response],web=True)
        self.assertEqual(len(search),1);self.assertLessEqual(len(requests),4)
        self.assertNotIn("finish",[e["type"] for e in events]);sessions.append_turn.assert_not_awaited()


class WebAndCancellation(unittest.IsolatedAsyncioTestCase):
    async def test_stream_route_rejects_missing_permission_and_bad_schema_before_models(self):
        from fastapi import FastAPI
        from dataclasses import replace
        from app.api.ai import router
        from app.api.auth import get_current_user
        app=FastAPI();app.include_router(router)
        app.dependency_overrides[get_current_user]=lambda:replace(actor(),permissions=())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            response=await client.post('/ai/chat/stream',json=payload().model_dump(by_alias=True))
            self.assertEqual(response.status_code,403)
            app.dependency_overrides[get_current_user]=lambda:actor()
            response=await client.post('/ai/chat/stream',json={"messages":[],"sessionId":"01"})
            self.assertEqual(response.status_code,422)

    async def test_secret_queries_disabled_and_errors(self):
        cfg=config(web_search_enabled=True,bocha_api_key=SecretStr("private-long-key"))
        attempts=[]
        async def handler(request):attempts.append(1);return httpx.Response(500,text="raw private upstream error")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            web=WebSearchService(client,cfg)
            with self.assertRaises(HTTPException):await web.search("find private-long-key")
            self.assertEqual(attempts,[])
            with self.assertRaises(HTTPException) as caught:await web.search("public Python")
            self.assertEqual(len(attempts),1);self.assertNotIn("private",caught.exception.detail)

    async def test_disconnect_cancels_silent_producer_and_closes(self):
        entered=asyncio.Event();closed=asyncio.Event();sent=[]
        async def body():
            try:
                yield packet("start");entered.set();await asyncio.Event().wait()
            finally:closed.set()
        async def receive():await entered.wait();return {"type":"http.disconnect"}
        async def send(item):sent.append(item)
        await asyncio.wait_for(ChatStreamingResponse(body())({"type":"http","asgi":{"spec_version":"2.4"}},receive,send),2)
        self.assertTrue(closed.is_set());self.assertEqual(len(sent),2)
