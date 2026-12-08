"""python -m app.evaluation默认只列计划；run/评分/publish须显式指定。"""
import argparse
import asyncio
import json
from pathlib import Path
from uuid import uuid4
from app.core.config import settings
from app.observability.tracing import TraceService
from app.evaluation.models import Dataset
from app.evaluation.dataset import default_dataset
from app.evaluation.runner import evaluate, run_plan, publish_report
from app.evaluation.runtime import evaluation_runtime, check_manifest


async def run(args,dataset):
    if not args.token_file:raise ValueError('执行需要包含有效access token的本机文件；不要把token写进命令行')
    token=Path(args.token_file).read_text(encoding='utf-8').strip()
    if not token:raise ValueError('token文件为空')
    # CLI执行本身只产本地报告；发布单独动作，不因生产追踪开关而隐式上传实验内容。
    trace=TraceService(settings.model_copy(update={'langfuse_enabled':False}))
    path=Path(args.output) if args.output else Path(__file__).resolve().parents[2]/'tmp/evaluations'/('run-'+uuid4().hex+'.json')
    async with evaluation_runtime(settings,token) as runtime:
        report=await evaluate(dataset,runtime.service,runtime.actor,runtime.reauthenticate,runtime.answer,path,
            limit=args.limit,judge=args.judge,concurrency=args.concurrency,
            preflight=lambda _:check_manifest(dataset,runtime),sanitizer=trace.clean)
    print(json.dumps({'report':str(path.resolve()),'state':report['state'],'case_counts':report['case_counts'],
        'model_calls':report['model_calls'],'judge_calls':report['judge_calls'],'summary':report['summary']},ensure_ascii=False,indent=2))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset');parser.add_argument('--filter');parser.add_argument('--run',action='store_true')
    parser.add_argument('--judge',action='store_true');parser.add_argument('--limit',type=int,default=3)
    parser.add_argument('--concurrency',type=int,default=1);parser.add_argument('--token-file');parser.add_argument('--output')
    parser.add_argument('--publish',metavar='SAVED_REPORT')
    args=parser.parse_args()
    if args.publish:
        path=Path(args.publish);report=json.loads(path.read_text(encoding='utf-8'))
        marker=path.with_suffix('.publish.json')
        if not settings.langfuse_enabled:raise ValueError('Langfuse未启用，未上传')
        if not report.get('synthetic'):raise ValueError('本版只发布明确合成报告')
        with marker.open('x',encoding='utf-8') as f:json.dump({'status':'started'},f)
        trace=TraceService(settings,allow_experiments=True)
        try:
            result=publish_report(report,trace)
            marker.write_text(json.dumps({'status':'submitted',**result},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
            print(json.dumps(result,ensure_ascii=False))
        finally:asyncio.run(trace.close())
        return
    dataset=Dataset.model_validate_json(Path(args.dataset).read_text(encoding='utf-8')) if args.dataset else default_dataset()
    if args.filter:dataset=dataset.model_copy(update={'cases':[c for c in dataset.cases if args.filter in (c.id,c.suite)]})
    if not dataset.cases:raise ValueError('没有匹配题目，未调用模型')
    if not args.run:print(json.dumps(run_plan(dataset,limit=args.limit,judge=args.judge,concurrency=args.concurrency),ensure_ascii=False,indent=2))
    else:asyncio.run(run(args,dataset))


if __name__=='__main__':main()
