"""每题独立的真实执行记录及前置调用预算；不记录认证对象。"""
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import monotonic
from fastapi import HTTPException

active_capture = ContextVar('kh_eval_capture', default=None)


@dataclass
class CallBudget:
    limit: int = 45
    judge_limit: int = 9
    used: int = 0
    judges: int = 0

    def reserve(self, judge=False):
        if self.used >= self.limit or judge and self.judges >= self.judge_limit:
            raise HTTPException(429, '评测模型调用预算已用尽')
        self.used += 1
        if judge: self.judges += 1


@dataclass
class EvalCapture:
    case_id: str
    question: str
    budget: CallBudget = field(default_factory=CallBudget)
    calls: list = field(default_factory=list)
    tools: list = field(default_factory=list)
    retrievals: list = field(default_factory=list)
    plan: dict = field(default_factory=dict)
    answer: str | None = None
    sources: list = field(default_factory=list)
    error: dict | None = None
    turn: object = None
    started: float = field(default_factory=monotonic)

    def reserve(self, purpose):
        judge = purpose.startswith('judge:')
        cap = 3 if judge else 12
        if sum(c['purpose'].startswith('judge:') == judge for c in self.calls) >= cap:
            raise HTTPException(429, '本题模型调用预算已用尽')
        self.budget.reserve(judge)
        row = {'purpose': purpose, 'status': 'started'}; self.calls.append(row); return row

    def tool_start(self, name, args, kwargs):
        row = {'name': name, 'args': list(args), 'kwargs': kwargs, 'status': 'started'}
        self.tools.append(row); return row

    def tool_end(self, row, result=None, error=None):
        row['status'] = 'failed' if error else 'completed'
        if error: row['error'] = error
        else: row['output'] = result

    async def revalidate(self):
        if self.turn: await self.turn.check()

    def snapshot(self):
        from app.services.chat_memory import merge_evidence, hit_evidence
        graphs = [r.view for r in self.turn.graph_results] if self.turn else []
        return {'case_id': self.case_id, 'question': self.question, 'status': 'failed' if self.error else 'completed',
            'answer': self.answer, 'sources': self.sources, 'plan': self.plan, 'calls': list(self.calls),
            'tools': self.tools, 'retrievals': self.retrievals, 'graph': graphs,
            'web': list(self.turn.web_items) if self.turn else [], 'error': self.error,
            'duration_seconds': round(monotonic()-self.started, 3), 'context_evidence': merge_evidence(hit_evidence(self.turn.seen), self.turn.graph_evidence()) if self.turn else None}


def reserve_model(purpose):
    capture = active_capture.get()
    return capture.reserve(purpose) if capture else None
