"""有限本地评测；先写started检查点、失败不自动重放，不创建业务资源。"""
import asyncio
import json
from pathlib import Path
from datetime import datetime, timezone
from app.evaluation.capture import EvalCapture, CallBudget, active_capture
from app.evaluation.scoring import rule_scores, judge_scores, aggregate, judge_specs
from app.evaluation.models import score


def run_plan(dataset, *, limit=3, judge=False, concurrency=1):
    if not 1<=limit<=3 or not 1<=concurrency<=2: raise ValueError('本版限制最多3题，并发1或2')
    cases = dataset.cases[:limit]
    return {'dataset':dataset.name,'cases':[c.id for c in cases], 'judge':judge,'concurrency':concurrency,
        'max_model_calls':len(cases)*(15 if judge else 12), 'max_judge_calls':len(cases)*3 if judge else 0,
        'timeout_seconds':600,'memory':'disabled','persistence':'none','upload':'explicit publish only',
        'fixture': 'manifest required' if dataset.requires_fixture else 'no fixture requested'}


async def evaluate(dataset, service, actor, reauthenticate, answer, path, *, limit=3, judge=False,
                   concurrency=1, preflight=None, judge_limit=None, sanitizer=None):
    plan = run_plan(dataset, limit=limit, judge=judge, concurrency=concurrency)
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    if path.with_suffix('.jsonl').exists():raise FileExistsError('该run的journal已存在，禁止重跑')
    # 独占创建：同一run路径存在就拒绝，绝不因失败重跑收费题。
    with path.open('x',encoding='utf-8') as f: f.write('{}\n')
    journal = path.with_suffix('.jsonl')
    report = {'plan':plan,'synthetic':dataset.synthetic,'started_at':datetime.now(timezone.utc).isoformat(),
              'state':'running','rows':[],'summary':{},'run_id':path.stem}
    budget = CallBudget(plan['max_model_calls'], min(plan['max_judge_calls'],judge_limit) if judge_limit is not None else plan['max_judge_calls'])
    def persist(event=None):
        document = sanitizer(report) if sanitizer else report
        path.write_text(json.dumps(document,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        if event:
            with journal.open('a',encoding='utf-8') as f:f.write(json.dumps(sanitizer(event) if sanitizer else event,ensure_ascii=False)+'\n')
    semaphore = asyncio.Semaphore(concurrency)
    async def one(case):
        async with semaphore:
            record={'case_id':case.id,'question':case.question,'state':'started','scores':[]}
            report['rows'].append(record); persist({'case_id':case.id,'state':'started'})
            capture=EvalCapture(case.id,case.question,budget)
            try:
                if dataset.requires_fixture and dataset.manifest is None: raise ValueError('blocked_fixture: missing manifest')
                if preflight: await preflight(case)
                output=await service.run_for_eval(case.question,actor,reauthenticate,capture)
                record['output']=output
                if preflight: await preflight(case)
                token=active_capture.set(capture)
                try:
                    record['scores']=rule_scores(case,output)+await judge_scores(case,output,capture,answer,
                        enabled=judge,before_judge=(lambda:preflight(case)) if preflight else None)
                finally:active_capture.reset(token)
                record['state']=output['status']; record['output']['calls']=capture.calls
            except asyncio.CancelledError:
                record['state']='cancelled'
                record['output']=capture.snapshot()
                raise
            except Exception as exc:
                record['state']='blocked_fixture' if isinstance(exc,ValueError) and str(exc).startswith('blocked_fixture') else 'failed'
                record['error']={'type':type(exc).__name__,'status':getattr(exc,'status_code',None)}
                record['output']={**capture.snapshot(),'status':'failed','error':record['error']}
                record['scores']=rule_scores(case,{**record['output'],'status':'failed'})+[score(n,status='failed',comment=record['state']) for n,_,_,_ in judge_specs(case)]
            finally: persist({'case_id':case.id,'state':record['state']})
    try:
        async with asyncio.timeout(600):
            async with asyncio.TaskGroup() as group:
                for case in dataset.cases[:limit]:group.create_task(one(case))
        report['state']='completed'
    except TimeoutError:
        report['state']='timeout'
        for row in report['rows']:
            if row['state'] in ('started','cancelled'):row['state']='timeout'
    finally:
        report['summary']=aggregate(report['rows'])
        report['case_counts']={s:sum(r['state']==s for r in report['rows']) for s in sorted({r['state'] for r in report['rows']})}
        report['model_calls']=budget.used;report['judge_calls']=budget.judges
        persist()
    return report


def publish_report(report, trace):
    """只发布已有结果：官方runner的task返回已保存输出，绝不再调用业务/模型。"""
    if not trace.client: raise ValueError('Langfuse未配置或启用，未上传')
    if not report.get('synthetic'): raise ValueError('本版平台发布限明确合成报告')
    from langfuse import Evaluation
    rows = report['rows']; saved = {r['case_id']:r for r in rows}
    data=[{'input':{'case_id':r['case_id'],'question':r['question']},'expected_output':{},'metadata':{'case_id':r['case_id']}} for r in rows]
    def task(*,item,**kwargs): return trace.clean(saved[item['input']['case_id']])
    def evaluator(*,output,**kwargs):
        return [Evaluation(name=s['name'],value=s['value'],comment=s['comment']) for s in output.get('scores',[]) if s['status']=='ok']
    # 原流程根名称固定，实验父span也记录；仅记录已授权的业务内容，并统一遮蔽凭据。
    result=trace.client.run_experiment(name='kh.agentic-rag',run_name=report['run_id'],data=data,
        task=task,evaluators=[evaluator],max_concurrency=1,
        metadata={'source':'saved-local-report','case_counts':json.dumps(report.get('case_counts',{}))})
    return {'experiment_id':result.experiment_id,'items':len(result.item_results),'model_calls':0}
