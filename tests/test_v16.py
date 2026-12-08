"""V16 memory contracts: authorization before context, cache parity, internal isolation."""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import httpx
import httpx2
from fastapi import HTTPException
from pydantic import SecretStr
from langchain_core.messages import AIMessage, HumanMessage
from app.core.ai import AnswerModel, create_answer_model
from app.services.chat_memory import ChatMemory, ShortMemory, MemoryContext, EMPTY_EVIDENCE, hit_evidence, merge_evidence, memory_data
from app.services.long_memory import Mem0Client, LongMemory, Classification
from app.services.chat_session import SessionChatService
from app.services.ai_stream import StreamChatService
from app.services.hybrid_retrieval import RetrievalResult
from app.schemas.ai import ChatRequest, ChatResponse
from test_v11 import config, actor, fixture
from test_v14 import completion, payload, decode


def memory(rows=(), model=None):
    source, body, _, hit = fixture()
    access = SimpleNamespace(scope=SimpleNamespace(read=AsyncMock(return_value=[source])),
        repository=SimpleNamespace(get_by_content_id=AsyncMock(return_value=body)), revalidate=AsyncMock())
    short = SimpleNamespace(load=AsyncMock(return_value=list(rows)), write=AsyncMock())
    service = ChatMemory(short, access, AnswerModel(model), config())
    return service, hit


def pairs(n, evidence=EMPTY_EVIDENCE):
    return [row for i in range(n) for row in ({"role":"user","content":f"问题{i}","evidence":None},
        {"role":"assistant","content":f"回答{i}","evidence":evidence})]


class HistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_memory_prompt_distinguishes_enabled_and_pending_write(self):
        self.assertIn('长期记忆未开启',memory_data(MemoryContext()).content)
        value=memory_data(MemoryContext(long_enabled=True,long_text='个人偏好')).content
        self.assertIn('长期记忆服务已开启',value)
        self.assertIn('本轮新增记忆异步处理',value)
        self.assertNotIn('只可确认本会话',value)

    async def test_followup_rewrite_receives_bounded_history_and_keeps_original_question(self):
        rows=pairs(2);rows[-1]['content']='VPN第二步：打开客户端。'+'长'*300
        model=SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content='{"standalone_query":"VPN第二步操作","intent":"kb"}')))
        service,_=memory(rows,model)
        ctx=await service.prepare('第二步呢','123',actor(),AsyncMock(return_value=actor()))
        submitted=json.loads(model.ainvoke.await_args.args[0][-1].content)
        self.assertEqual(submitted['question'],'第二步呢');self.assertEqual(len(submitted['history']),4)
        self.assertEqual(len(submitted['history'][-1]['text']),120)
        self.assertEqual(ctx.query,'VPN第二步操作');self.assertEqual(ctx.raw,rows)

    async def test_first_turn_planning_greeting_no_retrieval(self):
        model = SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content='{"standalone_query":"你好","intent":"chitchat"}')))
        service, _ = memory(model=model)
        ctx = await service.prepare("你好", None, actor(), AsyncMock(return_value=actor()))
        self.assertFalse(ctx.need_retrieve)
        self.assertEqual(service.calls["rewrite"], 1)
        self.assertEqual(model.ainvoke.await_args.kwargs["config"]["callbacks"], [])

    async def test_rewrite_failure_falls_back_original_and_retrieval_once(self):
        model=SimpleNamespace(ainvoke=AsyncMock(side_effect=RuntimeError("secret")))
        service,_=memory(model=model)
        ctx=await service.prepare("第二步呢", "123", actor(), AsyncMock(return_value=actor()))
        self.assertTrue(ctx.need_retrieve);self.assertEqual(ctx.query,"第二步呢")
        model.ainvoke.assert_awaited_once();self.assertNotIn("secret",str(ctx.notices))

    async def test_legacy_or_revoked_assistant_not_sent_to_planner(self):
        for evidence in (None, hit_evidence([fixture()[3]])):
            rows=pairs(1,evidence);rows[1]["content"]="sensitive-assistant"
            model=SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content='{"standalone_query":"q","intent":"kb"}')))
            service,_=memory(rows,model)
            service.access.scope.read.return_value=[]
            ctx=await service.prepare("q","123",actor(),AsyncMock(return_value=actor()))
            self.assertEqual([m.type for m in ctx.messages],["human"])
            self.assertNotIn("sensitive-assistant",str(model.ainvoke.await_args))
            self.assertEqual(ctx.raw[1]["content"],"sensitive-assistant")

    async def test_body_change_excludes_history_and_generation_change_aborts(self):
        service,hit=memory(pairs(1,hit_evidence([fixture()[3]])))
        ctx=await service.prepare("q","123",actor(),AsyncMock(return_value=actor()))
        self.assertEqual(len(ctx.messages),2)
        service.access.repository.get_by_content_id.return_value["version"]=2
        with self.assertRaises(HTTPException):await service.check(ctx,actor(),AsyncMock(return_value=actor()))
        newer=await service.prepare("q","123",actor(),AsyncMock(return_value=actor()))
        self.assertEqual(len(newer.messages),1)

    async def test_inherited_evidence_preserved_and_conflicts_refused(self):
        evidence=hit_evidence([fixture()[3]])
        self.assertEqual(merge_evidence(evidence,evidence),evidence)
        changed=json.loads(json.dumps(evidence));changed["documents"][0]["version"]=2
        with self.assertRaises(ValueError):merge_evidence(evidence,changed)

    async def test_summary_trigger_keep_and_no_storage_mutation(self):
        from langchain_core.language_models.fake_chat_models import FakeListChatModel
        service,_=memory(pairs(6), FakeListChatModel(responses=["摘要：用户关注VPN"]))
        ctx=MemoryContext(raw=pairs(6),messages=[m for i in range(6) for m in (HumanMessage(content=f"q{i}"),AIMessage(content=f"a{i}"))])
        raw=json.dumps(ctx.raw)
        await service.summarize(ctx,actor(),AsyncMock(return_value=actor()))
        self.assertEqual(service.calls["summary"],1)
        self.assertEqual(len(ctx.messages),7)
        self.assertEqual(ctx.messages[-1].content,"a5")
        self.assertEqual(json.dumps(ctx.raw),raw);service.short.write.assert_not_awaited()

    async def test_summary_failure_once_recent_full_rounds(self):
        from langchain_core.language_models.fake_chat_models import FakeListChatModel
        service,_=memory(model=FakeListChatModel(responses=["unused"]))
        service.internal=AsyncMock(side_effect=RuntimeError("provider secret"))
        ctx=MemoryContext(messages=[m for i in range(7) for m in (HumanMessage(content=f"q{i}"),AIMessage(content=f"a{i}"))])
        await service.summarize(ctx,actor(),AsyncMock(return_value=actor()))
        service.internal.assert_awaited_once();self.assertEqual(len(ctx.messages),6)
        self.assertEqual(ctx.messages[0].content,"q4");self.assertNotIn("secret",str(ctx.messages))

    async def test_below_threshold_summary_no_call(self):
        service,_=memory(model=SimpleNamespace())
        ctx=MemoryContext(messages=[HumanMessage(content="hello")])
        await service.summarize(ctx,actor(),AsyncMock(return_value=actor()))
        self.assertEqual(service.calls["summary"],0)

    async def test_budget_trims_old_complete_rounds(self):
        service,_=memory()
        ctx=MemoryContext(messages=[m for i in range(10) for m in (HumanMessage(content="q"*1000),AIMessage(content="a"*3000))])
        result=service.fit(ctx,[HumanMessage(content="current")])
        self.assertLess(len(result),20);self.assertEqual(result[0].type,"human")
        with self.assertRaises(HTTPException):service.fit(ctx,[HumanMessage(content="x"*40000)])

    async def test_plain_entry_never_summarizes(self):
        service,_=memory()
        ctx=MemoryContext(query="hello",need_retrieve=False)
        service.prepare=AsyncMock(return_value=ctx);service.summarize=AsyncMock()
        sessions=SimpleNamespace(preflight=AsyncMock(),append_turn=AsyncMock(return_value=ChatResponse(answer="你好",sources=[],session_id="123")))
        rag=SimpleNamespace(config=config(),slots=asyncio.Semaphore(1),retrieval=SimpleNamespace(access=service.access,retrieve=AsyncMock()),
            answer=SimpleNamespace(answer=AsyncMock(return_value="你好")))
        await SessionChatService(sessions,rag,service).run(ChatRequest(content="你好"),actor(),AsyncMock(return_value=actor()))
        service.summarize.assert_not_awaited();rag.retrieval.retrieve.assert_not_awaited()
        self.assertEqual(sessions.append_turn.await_args.kwargs["context_evidence"],EMPTY_EVIDENCE)


class CacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_fixed_key_ttl_last_twenty_start_history_overwrite(self):
        redis=SimpleNamespace(set=AsyncMock(),delete=AsyncMock())
        short=ShortMemory(None,redis,config())
        await short.write(1,"2",pairs(11))
        args=redis.set.await_args
        self.assertEqual(args.args[0],"{khub-auth}:chat-short:1:2:messages")
        self.assertEqual(args.kwargs["ex"],86400)
        self.assertEqual(len(json.loads(args.args[1])),20)
        await short.write(1,"2",pairs(1))
        self.assertEqual(len(json.loads(redis.set.await_args.args[1])),2)

    async def test_cache_failure_does_not_undo_commit(self):
        short=ShortMemory(None,SimpleNamespace(set=AsyncMock(side_effect=ConnectionError()),delete=AsyncMock(side_effect=ConnectionError())),config())
        await short.write(1,2,pairs(1));await short.forget(1,2)

    async def test_invalid_window_rejected(self):
        short=ShortMemory(None,None,config())
        for rows in ([{"role":"assistant","content":"x"}],pairs(11),[{"role":"user","content":""},{"role":"assistant","content":"x"}]):
            with self.assertRaises(ValueError):short.validate(rows)


class CloudTests(unittest.IsolatedAsyncioTestCase):
    async def test_classifier_requires_exact_disjoint_user_quotes(self):
        question='以后先给结论。仅本次讨论星湾。'
        valid=Classification(profile=['以后先给结论'],session=['仅本次讨论星湾'])
        self.assertIs(valid.validate_quotes(question),valid)
        for value in (Classification(profile=['模型新增事实'],session=[]),
                      Classification(profile=['先给结论'],session=['以后先给结论']),
                      Classification(profile=[''],session=[])):
            with self.assertRaises(ValueError):value.validate_quotes(question)

    async def test_remember_sends_only_corresponding_user_fragments(self):
        client=SimpleNamespace(add=AsyncMock())
        service=LongMemory(None,client,config())
        service.check_scopes=AsyncMock()
        service.memory=SimpleNamespace(internal=AsyncMock(return_value='{"profile":["以后先给结论"],"session":["仅本次讨论星湾"]}'))
        scopes=[{'id':'p','kind':'profile'},{'id':'s','kind':'session'}]
        await service.remember(actor(),'123','以后先给结论。仅本次讨论星湾。',scopes)
        self.assertEqual([c.args[-1] for c in client.add.await_args_list],['以后先给结论','仅本次讨论星湾'])
        service.memory.internal.assert_awaited_once()

    async def test_disabled_no_network(self):
        client=Mem0Client(None,config())
        self.assertFalse(client.configured)
        with self.assertRaises(ValueError):await client.add(1,{"id":"x","kind":"profile"},"q")

    async def test_scope_filters_ownership_and_only_user_add(self):
        calls=[]
        scope={"id":"random-scope","kind":"profile"}
        async def handle(request):
            calls.append(request)
            if request.url.path == '/v3/memories/':
                return httpx.Response(200,json={'count':1,'next':None,'results':[{'id':'00000000-0000-4000-8000-000000000001',
                    'session_id':'kh-v16-random-scope','metadata':{'kh_scope':'random-scope','kh_kind':'profile','kh_user':'1'}}]})
            if request.url.path.endswith('search/'):
                return httpx.Response(200,json={"results":[{"user_id":"kh-user-1","run_id":"kh-v16-random-scope",
                    "metadata":{"kh_scope":"random-scope","kh_kind":"profile","kh_user":"1"},"memory":"简短回答"}]})
            return httpx.Response(200,json={"event_id":"async-event"})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client=Mem0Client(http,config(mem0_enabled=True,mem0_api_key=SecretStr("test")))
            self.assertEqual(len(await client.search(1,scope,"query")),1)
            body=json.loads(calls[-1].content)
            self.assertIn({"run_id":"kh-v16-random-scope"},body["filters"]["AND"])
            await client.add(1,scope,"请简短回答")
            body=json.loads(calls[-1].content)
            self.assertEqual(body["messages"],[{"role":"user","content":"请简短回答"}])
            self.assertIn("Exclude current-session",body["custom_instructions"])
            self.assertIsNone(await client.delete(1,scope))
            self.assertEqual(calls[-1].url.path,'/v1/memories/00000000-0000-4000-8000-000000000001/')
            self.assertFalse(calls[-1].url.params)
            self.assertFalse(any(r.method=='DELETE' and r.url.path=='/v1/memories/' for r in calls))

    async def test_delete_foreign_scope_in_same_page_blocks_all_deletes(self):
        requests=[]
        async def handle(request):
            requests.append(request)
            return httpx.Response(200,json={'results':[
                {'id':'00000000-0000-4000-8000-000000000001','metadata':{'kh_scope':'s','kh_kind':'session','kh_user':'1'}},
                {'id':'00000000-0000-4000-8000-000000000002','metadata':{'kh_scope':'profile','kh_kind':'profile','kh_user':'1'}}]})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client=Mem0Client(http,config(mem0_enabled=True,mem0_api_key=SecretStr('test')))
            with self.assertRaises(ValueError):await client.delete(1,{'id':'s','kind':'session'})
            self.assertEqual(len(requests),1)

    async def test_search_rejects_wrong_supplier_session_alias(self):
        row={'memory':'secret','session_id':'wrong','metadata':{'kh_scope':'s','kh_kind':'profile','kh_user':'1'}}
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:httpx.Response(200,json={'results':[row]}))) as http:
            client=Mem0Client(http,config(mem0_enabled=True,mem0_api_key=SecretStr('test')))
            with self.assertRaises(ValueError):await client.search(1,{'id':'s','kind':'profile'},'q')

    async def test_foreign_scope_or_bad_body_rejected_no_retry(self):
        for response in ({"results":[{"user_id":"foreign","memory":"secret"}]},{"results":"bad"}):
            calls=[]
            async def handle(request):
                calls.append(request);return httpx.Response(200,json=response)
            async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
                client=Mem0Client(http,config(mem0_enabled=True,mem0_api_key=SecretStr("test")))
                with self.assertRaises(ValueError):await client.search(1,{"id":"x","kind":"profile"},"q")
                self.assertEqual(len(calls),1)

    async def test_http_failure_no_write_retry(self):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:httpx.Response(503))) as http:
            client=Mem0Client(http,config(mem0_enabled=True,mem0_api_key=SecretStr("test")))
            with self.assertRaises(httpx.HTTPStatusError):await client.add(1,{"id":"x","kind":"session"},"q")
            self.assertEqual(client.calls["add"],1)


class StreamingTests(unittest.IsolatedAsyncioTestCase):
    async def test_actual_agent_internal_json_hidden_and_greeting_saved(self):
        requests=[]
        async def handle(request):
            body=json.loads(request.content);requests.append(body)
            if len(requests)==1:
                return httpx2.Response(200,json={"id":"test","object":"chat.completion","created":1,"model":"test",
                    "choices":[{"index":0,"message":{"role":"assistant","content":'{"standalone_query":"你好","intent":"chitchat"}'},"finish_reason":"stop"}]})
            return httpx2.Response(200,content=completion([{"content":"你好！"}]),headers={"content-type":"text/event-stream"})
        cfg=config(ai_chat_api_key=SecretStr("test"),ai_chat_base_url="https://model.example/v1",ai_chat_model="test")
        async with create_answer_model(cfg,transport=httpx2.MockTransport(handle)) as answer:
            service,_=memory();service.answer=answer
            sessions=SimpleNamespace(preflight=AsyncMock(),append_turn=AsyncMock(return_value=ChatResponse(answer="你好！",sources=[],session_id="123")))
            retrieval=SimpleNamespace(access=service.access,retrieve=AsyncMock())
            rag=SimpleNamespace(config=cfg,slots=asyncio.Semaphore(1),retrieval=retrieval,answer=answer)
            stream=StreamChatService(sessions,rag,SimpleNamespace(configured=False),cfg,service)
            events=decode([x async for x in stream.events(payload(),actor(),AsyncMock(return_value=actor()))])
            self.assertIn("finish",[e["type"] for e in events])
            self.assertNotIn("standalone_query",json.dumps(events))
            retrieval.retrieve.assert_not_awaited();self.assertEqual(len(requests),2)
            self.assertEqual(answer.calls,1);self.assertEqual(service.calls["rewrite"],1)
