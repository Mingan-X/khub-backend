"""V18真实SDK并行事件及按源读图/历史/引用边界；供应商HTTP受控。"""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
import httpx2
from fastapi import HTTPException
from pydantic import SecretStr
from app.core.ai import create_answer_model
from app.services.graph_chat import GraphChatService, GraphRow, GraphResult, GraphProof, row_proof, graph_keywords, empty_graph
from app.services.agentic_retrieval import RoutePlan, RetrievalTurn
from app.services.chat_memory import merge_evidence, EMPTY_EVIDENCE, MemoryContext
from app.services.ai_stream import final_sources, StreamChatService
from app.schemas.ai import ChatResponse, GraphSource
from test_v11 import fixture, config, actor
from test_v14 import completion, payload, decode
from test_v16 import memory
from test_v17 import make_turn


def row(name='审批员', kind='mention', **extra):
    _, _, chunk, hit = fixture()
    return GraphRow(kind=kind, document_id='123', chunk_id=hit.hit.chunk_id, content=hit.hit.content,
        heading=hit.hit.heading, chunk_index=0, total_chunks=1, name=name if kind == 'mention' else '',
        **extra)


def graph_result():
    source = fixture()[0]; proof = row_proof(row(), 'test')
    return GraphResult({'query': '审批员', 'status': 'ok', 'text': '已核验图谱', 'truncated': False,
        'entities': [{'name': '审批员', 'type': 'ROLE', 'description': '审批角色', 'citation': 'G1'}],
        'relations': [], 'documents': [{'documentId': '123', 'title': 'Policy'}],
        'mentions': [{'documentId': '123', 'entity': '审批员', 'chunkId': fixture()[3].hit.chunk_id}]},
        [GraphSource(index=1, document_id='123', document_title='Policy', excerpt='审批员属于财务部', chunk_ids=[fixture()[3].hit.chunk_id])],
        [{'id': '123', 'key': source.key, 'version': 1, 'digest': fixture()[3].evidence.digest}], [proof])


class Contracts(unittest.TestCase):
    def test_words_bounded_deduplicated_english_and_non_kb_cleared(self):
        self.assertEqual(graph_keywords(['发票 / 报销', '流程', '发票', 'PostgreSQL']), ['发票', '报销', 'PostgreSQL'])
        self.assertEqual(graph_keywords(['如何报销？', 'x', 'a'*33]), [])
        self.assertEqual(len(graph_keywords([f'词语{i}' for i in range(10)])), 6)
        self.assertEqual(RoutePlan(intent='web', standalone_query='q', graph_queries=['发票']).graph_queries, [])

    def test_mixed_graph_document_citations_and_unknown_rejected(self):
        graph = graph_result()
        result = final_sources('文档[1]，关系[G1]', [fixture()[3]], [], graph_sources=graph.sources)
        self.assertEqual(len(result), 2); self.assertEqual(result[1].kind, 'graph')
        self.assertEqual(len(final_sources('关系[G1]', [], [], graph_sources=graph.sources)), 1)
        for text in ('关系[G2]', '关系[G01]', '关系[G0]', '关系[1]'):
            with self.assertRaises(HTTPException): final_sources(text, [], [], graph_sources=graph.sources)
        restored = ChatResponse.model_validate({'answer': '关系[G1]', 'sources': [graph.sources[0].model_dump(by_alias=True)]})
        self.assertEqual(restored.sources[0].kind, 'graph')

    def test_evidence_version1_unchanged_version2_merges_conflict_and_budget(self):
        self.assertEqual(merge_evidence(EMPTY_EVIDENCE), EMPTY_EVIDENCE)
        evidence = graph_result().evidence()
        self.assertEqual(merge_evidence(EMPTY_EVIDENCE, evidence)['version'], 2)
        changed = json.loads(json.dumps(evidence)); changed['graphs'][0]['digest'] = 'a'*64
        with self.assertRaises(ValueError): merge_evidence(evidence, changed)
        changed['documents'] = []
        with self.assertRaises(ValueError): merge_evidence(changed)


class GraphAccessTests(unittest.IsolatedAsyncioTestCase):
    def service(self):
        mem, _ = memory()
        chunk = SimpleNamespace(chunk_id=fixture()[3].hit.chunk_id, content=fixture()[3].hit.content,
            heading=None, chunk_index=0, total_chunks=1)
        mem.access.chunking = SimpleNamespace(chunk=lambda doc: [chunk])
        graph = SimpleNamespace(namespace='test', _operate=AsyncMock())
        service = GraphChatService(graph, mem.access, config())
        service._read = AsyncMock(return_value={'changed': False, 'candidates': [{'name': '审批员'}], 'rows': [row().model_dump()]})
        service.validate_proofs = AsyncMock(return_value=True)
        return service, mem

    async def test_verified_result_real_mentions_source_and_fingerprint(self):
        service, _ = self.service()
        result = await service.retrieve(['审批员'], actor(), AsyncMock(return_value=actor()))
        self.assertEqual(result.view['status'], 'ok')
        self.assertEqual(result.view['mentions'][0]['entity'], '审批员')
        self.assertEqual(result.sources[0].index, 1); self.assertEqual(len(result.proofs), 1)
        self.assertEqual(result.documents[0]['id'], '123')

    async def test_relation_without_both_same_source_mentions_never_returned(self):
        service, _ = self.service()
        relation = row(kind='relation', source='审批员', target='财务部', relation='属于', weight=1)
        service._read.return_value['rows'].append(relation.model_dump())
        result = await service.retrieve(['审批员'], actor(), AsyncMock(return_value=actor()))
        self.assertEqual(result.view['relations'], [])

    async def test_stale_chunk_unavailable_and_empty_are_distinct(self):
        service, _ = self.service()
        service._read.return_value['rows'][0]['content'] = 'stale'
        self.assertEqual((await service.retrieve(['审批员'], actor(), AsyncMock(return_value=actor()))).view['status'], 'stale')
        service._read.side_effect = RuntimeError('private database error')
        result = await service.retrieve(['审批员'], actor(), AsyncMock(return_value=actor()))
        self.assertEqual(result.view['status'], 'unavailable'); self.assertNotIn('private', str(result.view))
        service._read.reset_mock()
        self.assertEqual((await service.retrieve([], actor(), AsyncMock(return_value=actor()))).view['status'], 'skipped')

    async def test_candidate_overflow_does_not_send_partial_graph(self):
        service, _ = self.service(); service._read.return_value['rows'] *= 161
        result = await service.retrieve(['审批员'], actor(), AsyncMock(return_value=actor()))
        self.assertEqual(result.view['status'], 'unavailable'); self.assertTrue(result.view['truncated']); self.assertEqual(result.sources, [])

    async def test_entity_prefilter_truncation_is_reported_even_when_some_candidates_stale(self):
        service, _ = self.service()
        service._read.return_value['candidates'] += [{'name': 'stale'+str(i)} for i in range(20)]
        result = await service.retrieve(['审批员'], actor(), AsyncMock(return_value=actor()))
        self.assertTrue(result.view['truncated']); self.assertEqual(len(result.view['entities']), 1)

    async def test_reauthentication_failure_not_graph_degradation(self):
        service, _ = self.service()
        with self.assertRaises(HTTPException):
            await service.retrieve(['审批员'], actor(), AsyncMock(side_effect=HTTPException(403, 'revoked')))
        service._read.assert_not_awaited()

    async def test_used_graph_change_or_outage_stops_answer(self):
        service, _ = self.service(); result = graph_result()
        service.validate_proofs.return_value = False
        with self.assertRaises(HTTPException) as error: await service.check(result.evidence(), actor(), AsyncMock(return_value=actor()))
        self.assertEqual(error.exception.status_code, 409)
        service.validate_proofs.side_effect = RuntimeError('offline')
        with self.assertRaises(HTTPException) as error: await service.check(result.evidence(), actor(), AsyncMock(return_value=actor()))
        self.assertEqual(error.exception.status_code, 503)

    async def test_history_graph_reextraction_excludes_old_assistant_without_erasing_display(self):
        service, mem = self.service(); mem.graph = service
        evidence = graph_result().evidence()
        mem.short.load.return_value = [{'role': 'user', 'content': '审批员是谁'}, {'role': 'assistant', 'content': '旧图关系[G1]', 'evidence': evidence}]
        service.validate_proofs.return_value = False
        ctx = await mem.prepare('再说一遍', '123', actor(), AsyncMock(return_value=actor()))
        self.assertEqual([m.type for m in ctx.messages], ['human'])
        self.assertEqual(ctx.raw[-1]['content'], '旧图关系[G1]')

    async def test_exact_proofs_independent_of_unrelated_revision(self):
        service, _ = self.service()
        service.validate_proofs = GraphChatService.validate_proofs.__get__(service)
        evidence = graph_result().evidence(); sources = {fixture()[0].id: fixture()[0]}
        self.assertTrue(await service.validate_proofs(evidence['graphs'], sources))
        service._read.return_value['rows'][0]['description'] = 'changed extraction'
        self.assertFalse(await service.validate_proofs(evidence['graphs'], sources))

    async def test_one_branch_error_cancels_other_plain_task_and_preserves_failure(self):
        turn = make_turn()
        started, closed = asyncio.Event(), asyncio.Event()
        async def graph_read(*args):
            started.set()
            try: await asyncio.Event().wait()
            finally: closed.set()
        async def failed_retrieve(*args):
            await started.wait(); raise HTTPException(409, '来源改变')
        turn.graph = SimpleNamespace(retrieve=AsyncMock(side_effect=graph_read), check=AsyncMock())
        turn.retrieval.retrieve.side_effect = failed_retrieve
        with self.assertRaises(HTTPException) as exc: await turn.run_plain()
        self.assertEqual(exc.exception.status_code, 409); self.assertTrue(closed.is_set())
        self.assertEqual(turn.tasks, set())

    async def test_second_graph_new_words_only_stable_source_number_and_limit(self):
        turn = make_turn(hits=[], outputs=['{"query":"第二个词"}'])
        turn.graph = SimpleNamespace(retrieve=AsyncMock(side_effect=lambda *a: graph_result()), check=AsyncMock())
        turn.plan.graph_queries = ['审批员']
        await turn.retrieve('第一次')
        await turn.retrieve_graph('审批员')
        with self.assertRaises(HTTPException): await turn.retrieve_graph('审批员')
        await turn.retrieve_graph('财务部')
        self.assertEqual(len(turn.graph_sources), 1); self.assertEqual(turn.graph_sources[0].index, 1)
        with self.assertRaises(HTTPException): await turn.retrieve_graph('项目甲')
        self.assertEqual(turn.graph.retrieve.await_count, 2)

    async def test_empty_plan_graph_does_not_query_all_nodes(self):
        service, _ = self.service()
        result = await service.retrieve(['什么', '流程'], actor(), AsyncMock(return_value=actor()))
        self.assertEqual(result.view['status'], 'skipped'); service._read.assert_not_awaited()


class ParallelSDK(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, mode='good'):
        cfg = config(ai_chat_api_key=SecretStr('test'), ai_chat_base_url='https://answer.test/v1', ai_chat_model='test')
        requests = []; kb_entered, graph_entered = asyncio.Event(), asyncio.Event()
        mem, _ = memory()
        graph = SimpleNamespace(check=AsyncMock())
        async def graph_read(*args):
            graph_entered.set(); await asyncio.wait_for(kb_entered.wait(), 1)
            if mode == 'source_failure': raise HTTPException(409, '图谱来源变化')
            return graph_result()
        graph.retrieve = AsyncMock(side_effect=graph_read)
        async def retrieve(*args):
            kb_entered.set(); await asyncio.wait_for(graph_entered.wait(), 1)
            if mode == 'source_failure': await asyncio.Event().wait()
            from app.services.hybrid_retrieval import RetrievalResult
            return RetrievalResult([fixture()[3]], 'hybrid', 'applied', 0)
        async def handler(request):
            body = json.loads(request.content); requests.append(body)
            system = body['messages'][0]['content']
            if 'standalone_query' in system:
                value = {'intent': 'kb', 'standalone_query': '审批员', 'graph_queries': ['审批员']}
            elif '"relevant"' in system:
                value = {'relevant': True, 'reason': '有原文'}
            elif not any(m['role'] == 'tool' for m in body['messages']):
                names = ['retrieve_knowledge', 'retrieve_graph'] if mode in ('good', 'source_failure') else ['retrieve_knowledge', 'rewrite_query'] if mode == 'dependent' else ['retrieve_knowledge']
                response = completion([{'role': 'assistant', 'tool_calls': [{'index': i, 'id': str(i), 'type': 'function',
                    'function': {'name': name, 'arguments': json.dumps({'query': '审批员'}) if name != 'rewrite_query' else '{}'}} for i, name in enumerate(names)]}], 'tool_calls')
                return httpx2.Response(200, content=response, headers={'content-type': 'text/event-stream'})
            else:
                return httpx2.Response(200, content=completion([{'content': '审批说明[1]，岗位关系[G1]。'}]), headers={'content-type': 'text/event-stream'})
            return httpx2.Response(200, json={'id': 'v18', 'object': 'chat.completion', 'created': 1, 'model': 'test',
                'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': json.dumps(value, ensure_ascii=False)}, 'finish_reason': 'stop'}]})
        sessions = SimpleNamespace(preflight=AsyncMock(), append_turn=AsyncMock())
        async def save(a, sid, q, result, **kw): return result.model_copy(update={'session_id': '123'})
        sessions.append_turn.side_effect = save
        async with create_answer_model(cfg, transport=httpx2.MockTransport(handler)) as answer:
            mem.answer = answer
            retrieval = SimpleNamespace(retrieve=AsyncMock(side_effect=retrieve), access=mem.access)
            rag = SimpleNamespace(answer=answer, retrieval=retrieval, config=cfg, slots=asyncio.Semaphore(1))
            events = decode([e async for e in StreamChatService(sessions, rag, SimpleNamespace(configured=False), cfg, mem, graph).events(payload(), actor(), AsyncMock(return_value=actor()))])
        return events, sessions, requests, graph, retrieval

    async def test_actual_sdk_parallel_tools_both_enter_before_finishing_and_mixed_sources_saved(self):
        events, sessions, requests, graph, retrieval = await self.exercise()
        self.assertEqual(events[-1]['type'], 'finish', events)
        self.assertTrue(next(r['parallel_tool_calls'] for r in requests if r.get('tools')))
        self.assertEqual([s.kind for s in sessions.append_turn.await_args.args[3].sources if isinstance(s, GraphSource)], ['graph'])
        self.assertEqual(sessions.append_turn.await_args.kwargs['context_evidence']['version'], 2)
        self.assertIn('data-graph', [e['type'] for e in events]); graph.retrieve.assert_awaited_once(); retrieval.retrieve.assert_awaited_once()

    async def test_dependent_or_missing_parallel_branch_refused_before_tools(self):
        for mode in ('dependent', 'single'):
            events, sessions, _, graph, retrieval = await self.exercise(mode)
            self.assertNotIn('finish', [e['type'] for e in events]); sessions.append_turn.assert_not_awaited()
            graph.retrieve.assert_not_awaited(); retrieval.retrieve.assert_not_awaited()

    async def test_parallel_source_failure_cancels_sibling_and_does_not_save(self):
        events, sessions, _, _, _ = await asyncio.wait_for(self.exercise('source_failure'), 3)
        self.assertNotIn('finish', [e['type'] for e in events]); sessions.append_turn.assert_not_awaited()
        self.assertTrue(any(e['type'] == 'error' for e in events))
        self.assertTrue(any(e.get('errorText') == '图谱来源变化' for e in events))
