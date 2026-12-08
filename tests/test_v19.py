"""V19真实Langfuse/OTel内存出口、真实Agent受控HTTP、评测副作用与评分预算。"""
import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4
import httpx2
from fastapi import HTTPException
from pydantic import SecretStr
from langchain_core.messages import AIMessage, HumanMessage
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from app.core.ai import create_answer_model, AnswerModel
from app.observability.tracing import TraceService, observation
from app.evaluation.capture import EvalCapture, CallBudget, active_capture
from app.evaluation.dataset import default_dataset
from app.evaluation.models import Case, Expected, Dataset
from app.evaluation.scoring import rule_scores, judge_scores, aggregate
from app.evaluation.runner import evaluate, run_plan, publish_report
from app.services.ai_stream import StreamChatService
from app.services.agentic_retrieval import isolated_text
from test_v11 import config, actor
from test_v14 import completion, payload, decode


def trace_config():
    return config(langfuse_enabled=True,langfuse_public_key=SecretStr('pk-lf-test-'+uuid4().hex),
        langfuse_secret_key=SecretStr('private-langfuse-test-key'),langfuse_base_url='https://trace.test',
        ai_chat_api_key=SecretStr('private-answer-test-key'))


def output(**changes):
    return {'case_id':'test','question':'问题','status':'completed','answer':'回答','sources':[],
        'plan':{'intent':'kb'},'tools':[],'retrievals':[],'graph':[],'web':[],**changes}


def case(**exp):return Case(id='test',suite='test',question='问题',expected=Expected(intent='kb',**exp))


class TraceTests(unittest.IsolatedAsyncioTestCase):
    async def test_official_OTLP_HTTP_payload_keeps_content_masks_secret(self):
        from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
        import threading
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
        bodies=[]
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                bodies.append(self.rfile.read(int(self.headers['Content-Length'])))
                self.send_response(200);self.end_headers()
            def log_message(self,*args):pass
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        exporter=OTLPSpanExporter(endpoint=f'http://127.0.0.1:{server.server_port}/traces',timeout=2)
        trace=TraceService(trace_config(),exporter=exporter)
        try:
            with trace.span('http-test',input='合法问题 private-answer-test-key') as span:span.update(output='完整答案')
            await asyncio.to_thread(trace.client.flush)
            self.assertEqual(len(bodies),1)
            data=ExportTraceServiceRequest.FromString(bodies[0]);text=str(data)
            self.assertIn('完整答案',text);self.assertNotIn('private-answer-test-key',text)
        finally:
            await trace.close();await asyncio.to_thread(server.shutdown);server.server_close();thread.join(timeout=2)

    async def test_disabled_does_not_construct_sdk_or_send(self):
        with patch('langfuse.Langfuse',side_effect=AssertionError('must not initialize')):
            service=TraceService(config())
            with service.span('chat',input='question') as s:s.update(output='answer')
            await service.close()
        self.assertIsNone(service.client)

    async def test_actual_sdk_full_content_secret_mask_and_concurrent_parent_isolation(self):
        exporter=InMemorySpanExporter();service=TraceService(trace_config(),exporter=exporter)
        self.assertIsNotNone(service.client)
        async def one(label):
            with service.span('request-'+label,input={'question':label+'用户原话','api_key':'private-answer-test-key'}) as root:
                await asyncio.sleep(.01)
                with observation('tool',input={'query':label+'内部查询'},kind='tool') as child:
                    child.update(output={'documentTitle':'内部文档','context':label+'原文内容','token':'Bearer fake.auth.token'})
                root.update(output=label+'完整答案')
        await asyncio.gather(one('A'),one('B'))
        await asyncio.to_thread(service.client.flush)
        spans=exporter.get_finished_spans();self.assertEqual(len(spans),4)
        by_name={s.name:s for s in spans};a=by_name['kh.request-A'];b=by_name['kh.request-B']
        self.assertNotEqual(a.context.trace_id,b.context.trace_id)
        for s in spans:
            attrs=str(dict(s.attributes))
            self.assertNotIn('private-answer-test-key',attrs);self.assertNotIn('fake.auth.token',attrs)
        self.assertIn('用户原话',json.loads(a.attributes['langfuse.observation.input'])['question']);self.assertIn('完整答案',str(a.attributes))
        for s in spans:
            if s.name=='kh.tool':
                attrs=json.loads(s.attributes['langfuse.observation.input']);parent=a if attrs['query']=='A内部查询' else b
                self.assertEqual(s.parent.span_id,parent.context.span_id)
                self.assertIn('原文内容',json.loads(s.attributes['langfuse.observation.output'])['context'])
        await service.close()

    async def test_internal_isolation_retains_trace_without_callback_events(self):
        service=TraceService(trace_config(),exporter=InMemorySpanExporter())
        model=SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content='{"intent":"kb"}')))
        with service.span('request'):
            value=await isolated_text(AnswerModel(model),'rewrite',[HumanMessage(content='原问题')],1)
        self.assertIn('intent',value)
        self.assertEqual(model.ainvoke.await_args.kwargs['config']['callbacks'],[])
        await service.close()

    async def test_sdk_failure_does_not_skip_or_repeat_business(self):
        service=TraceService(config());service.client=SimpleNamespace(start_observation=lambda **k:(_ for _ in ()).throw(RuntimeError('failure')))
        called=[]
        with service.span('chat') as span:called.append(1);span.update(output='answer')
        self.assertEqual(called,[1]);self.assertEqual(service.failures,1)
        service.client=None

    async def test_exception_text_not_recorded_in_event_or_status(self):
        exporter=InMemorySpanExporter();service=TraceService(trace_config(),exporter=exporter)
        with self.assertRaises(RuntimeError):
            with service.span('failed'):raise RuntimeError('private exception stack value')
        await asyncio.to_thread(service.client.flush)
        span=exporter.get_finished_spans()[0]
        self.assertEqual(len(span.events),0);self.assertNotIn('private exception',str(span.attributes))
        await service.close()

    async def test_exporter_failure_does_not_replay_model_or_break_result(self):
        from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
        class FailedExporter(SpanExporter):
            def export(self,spans): return SpanExportResult.FAILURE
            def shutdown(self): pass
        service=TraceService(trace_config(),exporter=FailedExporter())
        model=SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content='real content')))
        with service.span('request'):
            value=await isolated_text(AnswerModel(model),'grade',[HumanMessage(content='input')],1)
        await service.close()
        self.assertEqual(value,'real content');model.ainvoke.assert_awaited_once()

    async def test_known_jwt_and_binary_payload_not_exported_as_credentials_or_media(self):
        service=TraceService(config())
        self.assertEqual(service.clean('eyJhbGciOiJIUzI1NiJ9.payload.signature'),'[REDACTED]')
        self.assertEqual(service.clean('data:image/png;base64,AAAA'),'[BINARY_OMITTED]')


class ScoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_precision_denominators_and_false_hit_direction(self):
        out=output(tools=[{'name':'retrieve_knowledge','status':'completed'}],retrievals=[{'query':'q','raw_hits':[{'document_id':'123','title':'短','content':'x'}],'graded_hits':[]}])
        values={s['name']:s for s in rule_scores(case(relevant_document_ids=['123']),out)}
        self.assertEqual(values['precision_at_5']['value'],1);self.assertEqual(values['precision_fixed_at_5']['value'],.2)
        values={s['name']:s for s in rule_scores(case(relevant_document_ids=[]),out)}
        self.assertEqual(values['false_hit']['value'],1)
        out['retrievals'][0]['graded_hits']=[{'title':'wrong'}]
        self.assertEqual(next(s['value'] for s in rule_scores(case(relevant_document_ids=[]),out) if s['name']=='false_hit'),0)

    async def test_title_matching_not_reverse_partial_and_failed_task_not_zero(self):
        out=output(retrievals=[{'query':'q','raw_hits':[{'document_id':'1','title':'差','content':'x'}],'graded_hits':[]}])
        self.assertEqual(next(s['value'] for s in rule_scores(case(relevant_titles=['差旅']),out) if s['name']=='hit_at_5'),0)
        values=rule_scores(case(),output(status='failed'))
        self.assertTrue(all(s['status']=='failed' and s['value'] is None for s in values))

    async def test_rewrite_requires_actual_different_second_search(self):
        out=output(tools=[{'name':'rewrite_query','status':'completed'}],retrievals=[{'query':'q','raw_hits':[],'graded_hits':[]}])
        self.assertEqual(next(s['value'] for s in rule_scores(case(expect_rewrite=True),out) if s['name']=='rewrite_loop'),0)
        out['retrievals'].append({'query':'different','raw_hits':[],'graded_hits':[]})
        self.assertEqual(next(s['value'] for s in rule_scores(case(expect_rewrite=True),out) if s['name']=='rewrite_loop'),1)

    async def test_tool_attempt_is_not_success_and_forbidden_failure_counts(self):
        out=output(tools=[{'name':'web_search','status':'failed'}])
        self.assertEqual(next(s['value'] for s in rule_scores(case(require_web=True),out) if s['name']=='tool_policy'),0)
        self.assertEqual(next(s['value'] for s in rule_scores(case(forbid_web=True),out) if s['name']=='tool_policy'),0)

    async def test_judge_graph_evidence_invalid_sets_and_no_retry(self):
        model=SimpleNamespace(ainvoke=AsyncMock(side_effect=[AIMessage(content='{"covered":["invented"],"missing":[],"forbiddenHit":[],"comment":"bad"}'),
            AIMessage(content='{"verdict":"supported","comment":"graph supports it"}')]))
        capture=EvalCapture('test','q');token=active_capture.set(capture)
        try:
            scores=await judge_scores(case(key_points=['point']),output(graph=[{'relations':[{'source':'A','target':'B','citation':'G1'}]}]),capture,AnswerModel(model),enabled=True)
        finally:active_capture.reset(token)
        self.assertEqual(scores[1]['status'],'failed');self.assertEqual(scores[2]['value'],1)
        self.assertIn('G1',model.ainvoke.await_args.args[0][-1].content);self.assertEqual(model.ainvoke.await_count,2)
        self.assertEqual(model.ainvoke.await_args.kwargs['temperature'],0)

    async def test_judge_failure_and_budget_are_counted_not_zero(self):
        model=SimpleNamespace(ainvoke=AsyncMock(side_effect=TimeoutError()))
        capture=EvalCapture('test','q',CallBudget(1,1));token=active_capture.set(capture)
        try:scores=await judge_scores(case(expect_refusal=True),output(),capture,AnswerModel(model),enabled=True)
        finally:active_capture.reset(token)
        self.assertTrue(all(s['value'] is None for s in scores));self.assertEqual(model.ainvoke.await_count,1)
        summary=aggregate([{'scores':scores}]);self.assertEqual(summary['refusal_quality']['valid'],0)


class RunnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_plan_nine_cases_without_network_or_duplicate_runs(self):
        dataset=default_dataset();self.assertEqual(len(dataset.cases),9)
        self.assertEqual(run_plan(dataset,judge=True)['max_model_calls'],45)
        service=SimpleNamespace(run_for_eval=AsyncMock())
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'run.json'
            report=await evaluate(dataset,service,actor(),AsyncMock(),None,path,limit=1)
            self.assertEqual(report['rows'][0]['state'],'blocked_fixture');service.run_for_eval.assert_not_awaited()
            with self.assertRaises(FileExistsError):await evaluate(dataset,service,actor(),AsyncMock(),None,path,limit=1)

    async def test_run_same_agent_no_sessions_or_mem0_and_actual_counters(self):
        requests=[]
        async def handler(req):
            body=json.loads(req.content);requests.append(body)
            if not body.get('stream'):
                return httpx2.Response(200,json={'id':'test','object':'chat.completion','created':1,'model':'test',
                    'choices':[{'index':0,'message':{'role':'assistant','content':'{"intent":"chitchat","standalone_query":"你好"}'},'finish_reason':'stop'}]})
            return httpx2.Response(200,content=completion([{'content':'你好！'}]),headers={'content-type':'text/event-stream'})
        cfg=config(ai_chat_api_key=SecretStr('test'),ai_chat_base_url='https://answer.test/v1',ai_chat_model='test')
        from test_v16 import memory
        mem,_=memory();mem.prepare=AsyncMock(side_effect=AssertionError('must not read memory'))
        sessions=SimpleNamespace(preflight=AsyncMock(side_effect=AssertionError('must not use session')),append_turn=AsyncMock(side_effect=AssertionError('must not save')))
        async with create_answer_model(cfg,transport=httpx2.MockTransport(handler)) as answer:
            rag=SimpleNamespace(answer=answer,slots=asyncio.Semaphore(1),retrieval=SimpleNamespace(access=mem.access,retrieve=AsyncMock()),config=cfg)
            service=StreamChatService(sessions,rag,SimpleNamespace(configured=False),cfg,mem)
            capture=EvalCapture('hello','你好')
            result=await service.run_for_eval('你好',actor(),AsyncMock(return_value=actor()),capture)
        self.assertEqual(result['status'],'completed');self.assertEqual(result['answer'],'你好！')
        self.assertEqual([c['purpose'] for c in result['calls']],['rewrite','agent'])
        mem.prepare.assert_not_awaited();sessions.append_turn.assert_not_awaited();sessions.preflight.assert_not_awaited()

    async def test_real_SDK_trace_enabled_stream_keeps_final_json_outside_internal_messages(self):
        # 复用原生SDK场景，加真实Langfuse出口验证追踪不改变SSE。
        from test_v16 import memory
        requests=[]
        async def handler(req):
            body=json.loads(req.content);requests.append(body)
            if not body.get('stream'):
                return httpx2.Response(200,json={'id':'test','object':'chat.completion','created':1,'model':'test',
                    'choices':[{'index':0,'message':{'role':'assistant','content':'{"intent":"chitchat","standalone_query":"你好"}'},'finish_reason':'stop'}]})
            return httpx2.Response(200,content=completion([{'content':'你好！'}]),headers={'content-type':'text/event-stream'})
        cfg=config(ai_chat_api_key=SecretStr('test'),ai_chat_base_url='https://answer.test/v1',ai_chat_model='test')
        trace=TraceService(trace_config(),exporter=InMemorySpanExporter())
        mem,_=memory()
        async def save(a,s,q,result,**kwargs):return result.model_copy(update={'session_id':'123'})
        sessions=SimpleNamespace(preflight=AsyncMock(),append_turn=AsyncMock(side_effect=save))
        try:
            async with create_answer_model(cfg,transport=httpx2.MockTransport(handler)) as answer:
                mem.answer=answer
                rag=SimpleNamespace(answer=answer,slots=asyncio.Semaphore(1),retrieval=SimpleNamespace(access=mem.access,retrieve=AsyncMock()),config=cfg)
                service=StreamChatService(sessions,rag,SimpleNamespace(configured=False),cfg,mem,trace=trace)
                events=decode([e async for e in service.events(payload(),actor(),AsyncMock(return_value=actor()))])
            self.assertEqual(events[-1]['type'],'finish')
            self.assertNotIn('standalone_query',''.join(e.get('delta','') for e in events))
            self.assertEqual(sessions.append_turn.await_count,1)
        finally:await trace.close()

    async def test_eval_rejects_permission_before_model(self):
        from dataclasses import replace
        denied=replace(actor(),permissions=())
        service=StreamChatService(None,None,None,config())
        with self.assertRaises(HTTPException) as e:await service.run_for_eval('q',denied,AsyncMock(return_value=denied),EvalCapture('case','q'))
        self.assertEqual(e.exception.status_code,403)

    async def test_failed_judge_does_not_hide_later_eligible_metrics(self):
        capture=EvalCapture('test','q',CallBudget(0,0));token=active_capture.set(capture)
        try: scores=await judge_scores(case(expect_refusal=True,key_points=['x']),output(),capture,
            AnswerModel(SimpleNamespace(ainvoke=AsyncMock())),enabled=True)
        finally:active_capture.reset(token)
        self.assertEqual(len(scores),3);self.assertTrue(all(s['status']=='failed' for s in scores))

    async def test_official_experiment_publishes_saved_results_without_task_rerun(self):
        exporter=InMemorySpanExporter();trace=TraceService(trace_config(),exporter=exporter,allow_experiments=True)
        report={'run_id':'test-run','synthetic':True,'rows':[{'case_id':'c','question':'q','state':'completed',
            'scores':[{'name':'intent_match','status':'ok','value':1.,'comment':'ok'}],'output':{'answer':'saved answer'}}]}
        # SDK实验入口真实执行，只替换平台项目查询和score上传，回答供应商未参与。
        with patch.object(trace.client,'_get_project_id',return_value='test-project'), patch.object(trace.client,'create_score'):
            result=await asyncio.to_thread(publish_report,report,trace)
        self.assertEqual(result['items'],1);self.assertEqual(result['model_calls'],0)
        self.assertTrue(exporter.get_finished_spans())
        await trace.close()
