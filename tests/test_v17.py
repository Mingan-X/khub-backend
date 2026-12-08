"""V17业务边界及真实LangChain/ChatOpenAI事件集成，HTTP供应商为受控替身。"""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import httpx2
from fastapi import HTTPException
from pydantic import SecretStr

from app.core.ai import create_answer_model
from app.schemas.ai import ChatRequest, ChatResponse
from app.services.agentic_retrieval import RetrievalTurn, RoutePlan, classify, isolated_text, INSUFFICIENT
from app.services.ai_stream import StreamChatService
from app.services.chat_session import SessionChatService
from app.services.hybrid_retrieval import RetrievalResult
from app.services.web_search import WebSearchService
from test_v11 import actor, config, fixture
from test_v14 import completion, decode, payload
from test_v16 import memory


def tool_response(name, args=None, *, count=1):
    return completion([{'role': 'assistant', 'tool_calls': [
        {'index': i, 'id': f'call_{name}_{i}', 'type': 'function',
         'function': {'name': name, 'arguments': json.dumps(args or {}, ensure_ascii=False)}} for i in range(count)]}], 'tool_calls')


def make_turn(*, intent='kb', question='加班餐补怎么报', query='加班餐补', hits=None, outputs=None):
    checked = AsyncMock()
    access = SimpleNamespace(revalidate=AsyncMock())
    retrieval = SimpleNamespace(access=access, retrieve=AsyncMock(return_value=RetrievalResult(
        [fixture()[3]] if hits is None else hits, 'hybrid', 'applied', 0)))
    invoke = AsyncMock(side_effect=outputs or ['{"relevant":true,"reason":"切题"}'])
    web = SimpleNamespace(configured=True, search=AsyncMock(return_value={'items': [], 'query': '公开查询'}))
    turn = RetrievalTurn(question, RoutePlan(intent=intent, standalone_query=query, public_query='公开查询'),
        5, retrieval, web, invoke, checked, actor(), AsyncMock(return_value=actor()))
    return turn


class RoutingAndGrading(unittest.IsolatedAsyncioTestCase):
    async def test_internal_timeout_cancels_isolated_task_without_retry(self):
        entered, closed = asyncio.Event(), asyncio.Event()
        async def wait_forever(*args, **kwargs):
            entered.set()
            try: await asyncio.Event().wait()
            finally: closed.set()
        model = SimpleNamespace(ainvoke=AsyncMock(side_effect=wait_forever))
        with self.assertRaises(TimeoutError):
            await isolated_text(SimpleNamespace(configured=True, model=model), 'grade', [], .02)
        self.assertTrue(entered.is_set()); self.assertTrue(closed.is_set())
        model.ainvoke.assert_awaited_once()

    async def test_request_cancel_reaches_isolated_model(self):
        entered, closed = asyncio.Event(), asyncio.Event()
        async def wait_forever(*args, **kwargs):
            entered.set()
            try: await asyncio.Event().wait()
            finally: closed.set()
        model = SimpleNamespace(ainvoke=AsyncMock(side_effect=wait_forever))
        task = asyncio.create_task(isolated_text(SimpleNamespace(configured=True, model=model), 'grade', [], 15))
        await entered.wait(); task.cancel()
        with self.assertRaises(asyncio.CancelledError): await task
        self.assertTrue(closed.is_set()); model.ainvoke.assert_awaited_once()

    async def test_five_intents_one_call_flags_and_fallback(self):
        for intent, kb, web in [('chitchat', False, False), ('profile', False, False),
                              ('kb', True, False), ('web', False, True), ('kb_then_web', True, True)]:
            invoke = AsyncMock(return_value=json.dumps({'intent': intent, 'standalone_query': '查询'}))
            plan, failed = await classify('问题', [], invoke, 15)
            self.assertEqual((plan.allow_retrieve, plan.allow_web, failed), (kb, web, False))
            invoke.assert_awaited_once()
        for invalid in ('{}', '{"intent":"unsafe","standalone_query":"q"}',
                        '{"intent":"kb","standalone_query":" "}', '{"intent":"web","standalone_query":"q","allowWeb":true}'):
            plan, failed = await classify('原问题', [], AsyncMock(return_value=invalid), 15)
            self.assertTrue(failed); self.assertEqual(plan.intent, 'kb'); self.assertEqual(plan.standalone_query, '原问题')

    async def test_empty_has_no_grade_and_one_rewrite_max_two_retrievals(self):
        turn = make_turn(hits=[], outputs=['{"query":"员工餐费补贴标准"}'])
        first = await turn.retrieve('餐补')
        self.assertEqual(first['eval']['reason'], 'empty'); turn.invoke.assert_not_awaited()
        await turn.rewrite(); second = await turn.retrieve(turn.retry_query)
        self.assertEqual(second['eval']['reason'], 'retried_empty')
        self.assertEqual(turn.invoke.await_count, 1)
        with self.assertRaises(HTTPException): await turn.retrieve('第三次')
        with self.assertRaises(HTTPException): await turn.rewrite()
        self.assertEqual(turn.retrieval.retrieve.await_count, 2)

    async def test_irrelevant_hidden_then_retry_relevant(self):
        turn = make_turn(outputs=['{"relevant":false,"reason":"差旅不等于加班餐补"}',
                                  '{"query":"员工加班餐费"}', '{"relevant":true,"reason":"有餐补条款"}'])
        first = await turn.retrieve('餐补')
        self.assertEqual(first['items'], []); self.assertEqual(first['context'], [])
        await turn.rewrite(); result = await turn.retrieve(turn.retry_query)
        self.assertEqual(result['eval']['reason'], 'retried_ok'); self.assertEqual(result['items'][0]['index'], 1)
        self.assertEqual(len(turn.seen), 2)
        with self.assertRaises(HTTPException): await turn.rewrite()

    async def test_grade_timeout_invalid_json_fail_open_but_not_relevant(self):
        for value in (TimeoutError(), RuntimeError('private'), '{"relevant":"true","reason":"bad"}'):
            turn = make_turn(outputs=[value])
            result = await turn.retrieve('餐补')
            self.assertTrue(result['eval']['ok']); self.assertEqual(result['eval']['reason'], 'unchecked')
            self.assertEqual(len(result['items']), 1); self.assertNotIn('private', str(result))
            self.assertEqual(turn.invoke.await_count, 1)

    async def test_grade_input_is_authorized_bounded_with_resolved_question(self):
        row = fixture()[3]
        from dataclasses import replace
        row = replace(row, hit=row.hit.model_copy(update={'content': '甲'*179+'😀'+'乙'*300}))
        turn = make_turn(question='这个找谁', query='差旅加签找谁', hits=[row]*8)
        await turn.retrieve(turn.plan.standalone_query)
        sent = json.loads(turn.invoke.await_args.args[1][-1].content)
        self.assertEqual(sent['question'], '这个找谁'); self.assertEqual(sent['standalone_question'], '差旅加签找谁')
        self.assertEqual(len(sent['hits']), 5); self.assertEqual(sent['hits'][0]['content'], row.hit.content)
        self.assertGreaterEqual(turn.retrieval.access.revalidate.await_count, 3)

    async def test_rewrite_failure_falls_back_distinct_original_or_ends(self):
        for previous, question, expected in [('短查询', '原问题', '原问题'), ('原问题', '原问题', '')]:
            turn = make_turn(question=question, hits=[], outputs=[TimeoutError()])
            await turn.retrieve(previous); result = await turn.rewrite()
            self.assertEqual(result['query'], expected); self.assertEqual(turn.kb_done, not bool(expected))

    async def test_repeated_rewrite_cannot_create_duplicate_query(self):
        turn = make_turn(question='相同词', hits=[], outputs=['{"query":" 相同词 "}'])
        await turn.retrieve('相同词'); result = await turn.rewrite()
        self.assertTrue(result['exhausted']); self.assertEqual(turn.retrieval.retrieve.await_count, 1)

    async def test_second_query_must_equal_generated_query(self):
        turn = make_turn(hits=[], outputs=['{"query":"新查询"}'])
        await turn.retrieve('首次'); await turn.rewrite()
        with self.assertRaises(HTTPException): await turn.retrieve('另一个查询')
        self.assertEqual(turn.retrieval.retrieve.await_count, 1)

    async def test_source_change_during_grade_cannot_be_swallowed(self):
        turn = make_turn()
        async def grade(*args):
            turn.retrieval.access.revalidate.side_effect = HTTPException(409, '资料已变')
            raise TimeoutError()
        turn.invoke.side_effect = grade
        with self.assertRaises(HTTPException) as caught: await turn.retrieve('q')
        self.assertEqual(caught.exception.status_code, 409)
        self.assertIsNone(turn.evaluation)

    async def test_retrieval_error_does_not_rewrite_or_web(self):
        turn = make_turn(intent='kb_then_web')
        turn.retrieval.retrieve.side_effect = HTTPException(503, 'ES不可用')
        with self.assertRaises(HTTPException): await turn.run_plain()
        turn.invoke.assert_not_awaited(); turn.web.search.assert_not_awaited()

    async def test_cancellation_of_grade_propagates_not_unchecked(self):
        turn = make_turn(outputs=[asyncio.CancelledError()])
        with self.assertRaises(asyncio.CancelledError): await turn.retrieve('q')
        self.assertIsNone(turn.evaluation)

    async def test_routes_web_budget_and_partial_success_limit(self):
        turn = make_turn(intent='web')
        await turn.run_plain(); turn.retrieval.retrieve.assert_not_awaited(); turn.web.search.assert_awaited_once()
        with self.assertRaises(HTTPException): await turn.search_web('again')
        mixed = make_turn(intent='kb_then_web')
        with self.assertRaises(HTTPException): await mixed.search_web('too early')
        await mixed.run_plain(); mixed.web.search.assert_not_awaited()
        kb = make_turn(hits=[], outputs=['{"query":"另一个词"}'])
        await kb.run_plain(); kb.web.search.assert_not_awaited()

    async def test_plain_mixed_uses_public_plan_not_rewritten_private_words(self):
        turn = make_turn(intent='kb_then_web', hits=[], outputs=['{"query":"内部项目甲"}'])
        await turn.run_plain()
        self.assertEqual(turn.web.search.await_args.args[0], '公开查询')

    async def test_missing_public_query_disables_plain_external_call(self):
        turn = make_turn(intent='web'); turn.plan.public_query = ''
        with self.assertRaises(HTTPException): await turn.run_plain()
        turn.web.search.assert_not_awaited()

    async def test_busy_and_early_final_are_refused(self):
        turn = make_turn(); turn.busy = True
        with self.assertRaises(HTTPException): await turn.retrieve('q')
        turn.retrieval.retrieve.assert_not_awaited()
        turn.busy = False
        with self.assertRaises(HTTPException): turn.require_answer()


class SDKIntegration(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, answers, *, intent='kb', grades=None, hits=None, rewrite='新查询',
                       grade_failure=False, source_failure=False, plain=False, timeout=120):
        requests, agent_requests, web_requests = [], [], []
        answer_index, grade_index = 0, 0
        async def handler(request):
            nonlocal answer_index, grade_index
            body = json.loads(request.content); requests.append(body)
            system = body['messages'][0]['content']
            if 'standalone_query' in system:
                value = {'intent': intent, 'standalone_query': '测试问题', 'public_query': 'Python 公开文档'}
            elif '"relevant"' in system:
                if source_failure: service.access.revalidate.side_effect = HTTPException(409, '来源变化')
                if grade_failure: return httpx2.Response(503, json={'error': {'message': 'synthetic fault'}})
                relevant = (grades or [True])[min(grade_index, len(grades or [True])-1)]; grade_index += 1
                value = {'relevant': relevant, 'reason': '内部评估文本，不属于答案'}
            elif '"query"' in system and '上次检索' in system:
                value = {'query': rewrite}
            else:
                agent_requests.append(body)
                answer = answers[min(answer_index, len(answers)-1)]; answer_index += 1
                if isinstance(answer, Exception): raise answer
                if body.get('stream'):
                    return httpx2.Response(200, content=answer, headers={'content-type': 'text/event-stream'})
                value = answer
            return httpx2.Response(200, json={'id': 'v17-test', 'object': 'chat.completion', 'created': 1, 'model': 'test',
                'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': json.dumps(value, ensure_ascii=False) if isinstance(value, dict) else value}, 'finish_reason': 'stop'}]})
        async def search(request):
            web_requests.append(json.loads(request.content))
            return httpx.Response(200, json={'code': 200, 'data': {'webPages': {'value': [
                {'name': 'Python', 'url': 'https://docs.python.org/3/', 'summary': 'Python文档'}]}}})
        cfg = config(ai_chat_api_key=SecretStr('test'), ai_chat_base_url='https://answer.test/v1', ai_chat_model='test',
            web_search_enabled=True, bocha_api_key=SecretStr('test-web'), rag_request_timeout_seconds=timeout)
        service, _ = memory()
        sessions = SimpleNamespace(preflight=AsyncMock(), append_turn=AsyncMock())
        async def saved(a, sid, q, result, **kw): return result.model_copy(update={'session_id': '123'})
        sessions.append_turn.side_effect = saved
        retrieval = SimpleNamespace(access=service.access, retrieve=AsyncMock(return_value=RetrievalResult(
            [fixture()[3]] if hits is None else hits, 'hybrid', 'applied', 0)))
        async with create_answer_model(cfg, transport=httpx2.MockTransport(handler)) as answer, httpx.AsyncClient(transport=httpx.MockTransport(search)) as client:
            service.answer = answer
            rag = SimpleNamespace(config=cfg, slots=asyncio.Semaphore(1), answer=answer, retrieval=retrieval)
            web = WebSearchService(client, cfg)
            if plain:
                result, _ = await SessionChatService(sessions, rag, service, web).run(ChatRequest(content='测试问题'), actor(), AsyncMock(return_value=actor()))
                events = result
            else:
                events = decode([v async for v in StreamChatService(sessions, rag, web, cfg, service).events(payload(), actor(), AsyncMock(return_value=actor()))])
        return events, sessions, requests, agent_requests, web_requests, service, retrieval

    async def test_actual_tool_grade_retry_tool_final_no_internal_json_or_context_leak(self):
        answers = [tool_response('retrieve_knowledge', {'query': '测试问题'}), tool_response('rewrite_query'),
            tool_response('retrieve_knowledge', {'query': '新查询'}), completion([{'content': '正确答案[1]'}])]
        events, sessions, requests, agent, web, service, _ = await self.exercise(answers, grades=[False, True])
        self.assertEqual(events[-1]['type'], 'finish', events)
        self.assertEqual(len(agent), 4); self.assertEqual(len(requests), 8); self.assertEqual(web, [])
        self.assertEqual([e['data']['reason'] for e in events if e['type'] == 'data-eval'], ['irrelevant', 'retried_ok'])
        text = ''.join(e.get('delta', '') for e in events if e['type'] == 'text-delta')
        self.assertEqual(text, '正确答案[1]')
        self.assertNotIn('standalone_query', text); self.assertNotIn('内部评估文本', text)
        self.assertFalse(any('context' in e.get('output', {}) for e in events if e['type'] == 'tool-output-available'))
        self.assertEqual(sessions.append_turn.await_args.args[3].answer, '正确答案[1]')
        self.assertEqual(service.calls['grade'], 2); self.assertEqual(service.calls['retry'], 1)

    async def test_mixed_exhausted_loop_then_real_tool_roundtrip(self):
        answers = [tool_response('retrieve_knowledge', {'query': '测试问题'}), tool_response('rewrite_query'),
            tool_response('retrieve_knowledge', {'query': '新查询'}), tool_response('web_search', {'query': 'Python docs'}),
            completion([{'content': '公开信息见[Python](https://docs.python.org/3/)'}])]
        events, _, _, agent, web, service, _ = await self.exercise(answers, intent='kb_then_web', hits=[])
        self.assertEqual(events[-1]['type'], 'finish', events); self.assertEqual(len(agent), 5)
        self.assertEqual(len(web), 1); self.assertEqual(service.calls['grade'], 0)

    async def test_grade_upstream_503_once_is_unchecked_and_answer_continues(self):
        events, sessions, requests, _, _, service, _ = await self.exercise([
            tool_response('retrieve_knowledge', {'query': '测试问题'}), completion([{'content': '答案[1]'}])], grade_failure=True)
        self.assertEqual(events[-1]['type'], 'finish', events)
        self.assertEqual(next(e['data']['reason'] for e in events if e['type'] == 'data-eval'), 'unchecked')
        self.assertEqual(service.calls['grade'], 1); self.assertEqual(len(requests), 4)
        self.assertEqual(sessions.append_turn.await_count, 1)

    async def test_source_change_after_failed_grade_aborts_no_save(self):
        events, sessions, _, _, web, _, _ = await self.exercise([
            tool_response('retrieve_knowledge', {'query': '测试问题'})], source_failure=True, grade_failure=True, intent='kb_then_web')
        self.assertNotIn('finish', [e['type'] for e in events]); sessions.append_turn.assert_not_awaited(); self.assertEqual(web, [])

    async def test_parallel_calls_refused_before_retrieval(self):
        events, sessions, _, _, _, _, retrieval = await self.exercise([tool_response('retrieve_knowledge', {'query': 'q'}, count=2)])
        self.assertNotIn('finish', [e['type'] for e in events]); retrieval.retrieve.assert_not_awaited(); sessions.append_turn.assert_not_awaited()

    async def test_early_web_or_answer_rejected_without_external_calls(self):
        for reply in (tool_response('web_search', {'query': 'q'}), completion([{'content': '不查就答[1]'}])):
            events, sessions, _, _, web, _, retrieval = await self.exercise([reply], intent='kb_then_web')
            self.assertNotIn('finish', [e['type'] for e in events]); self.assertEqual(web, [])
            retrieval.retrieve.assert_not_awaited(); sessions.append_turn.assert_not_awaited()

    async def test_second_web_is_blocked_after_one_http(self):
        events, sessions, _, agent, web, _, _ = await self.exercise([tool_response('web_search', {'query': 'Python'})], intent='web')
        self.assertEqual(len(web), 1); self.assertLessEqual(len(agent), 6); sessions.append_turn.assert_not_awaited()
        self.assertNotIn('finish', [e['type'] for e in events])

    async def test_secret_web_query_never_echoes_to_tool_card_or_provider(self):
        events, sessions, _, _, web, _, _ = await self.exercise([
            tool_response('web_search', {'query': 'search test-web', 'count': 1})], intent='web')
        self.assertEqual(web, []); sessions.append_turn.assert_not_awaited()
        self.assertNotIn('test-web', json.dumps(events))
        self.assertNotIn('tool-input-available', [e['type'] for e in events])

    async def test_legal_json_answer_preserved_and_no_empty_reasoning(self):
        events, sessions, _, _, _, _, retrieval = await self.exercise([completion([{'content': '{"query":"示例"}'}])], intent='chitchat')
        self.assertEqual(events[-1]['type'], 'finish', events)
        self.assertEqual(sessions.append_turn.await_args.args[3].answer, '{"query":"示例"}')
        self.assertNotIn('reasoning-start', [e['type'] for e in events]); retrieval.retrieve.assert_not_awaited()

    async def test_plain_web_and_kb_use_same_pipeline_without_summary(self):
        result, _, _, _, web, service, retrieval = await self.exercise(['[Python](https://docs.python.org/3/)'], intent='web', plain=True)
        self.assertIn('Python', result.answer); self.assertEqual(len(web), 1); retrieval.retrieve.assert_not_awaited()
        self.assertEqual(service.calls['summary'], 0)
        result, _, _, _, web, service, _ = await self.exercise(['答案[1]'], plain=True)
        self.assertEqual(result.answer, '答案[1]'); self.assertEqual(web, []); self.assertEqual(service.calls['grade'], 1)

    async def test_empty_kb_still_requires_rewrite_then_no_fact_answer(self):
        events, sessions, _, _, web, _, _ = await self.exercise([tool_response('retrieve_knowledge', {'query': '测试问题'}),
            tool_response('rewrite_query'), completion([{'content': INSUFFICIENT}])], hits=[], rewrite='测试问题')
        self.assertEqual(events[-1]['type'], 'finish', events)
        self.assertEqual(sessions.append_turn.await_args.args[3].sources, []); self.assertEqual(web, [])
