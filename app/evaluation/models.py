"""评测文件契约；只接受显式预期，不把缺失样本/评分解释成正确。"""
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, model_validator


class Expected(BaseModel):
    model_config = ConfigDict(extra='forbid')
    intent: Literal['chitchat', 'profile', 'kb', 'web', 'kb_then_web']
    require_retrieve: bool = False
    require_web: bool = False
    require_graph: bool = False
    forbid_retrieve: bool = False
    forbid_web: bool = False
    forbid_graph: bool = False
    expect_rewrite: bool = False
    expect_refusal: bool = False
    relevant_document_ids: list[str] | None = None
    relevant_titles: list[str] | None = None
    key_points: list[str] = Field(default_factory=list, max_length=20)
    must_not_contain: list[str] = Field(default_factory=list, max_length=20)
    judge_groundedness: bool = True


class Case(BaseModel):
    model_config = ConfigDict(extra='forbid')
    id: str = Field(pattern=r'^[a-z0-9_-]{1,64}$')
    suite: str = Field(max_length=64)
    question: str = Field(min_length=1, max_length=2000)
    expected: Expected


class Dataset(BaseModel):
    model_config = ConfigDict(extra='forbid')
    name: str = Field(pattern=r'^[a-z0-9_-]{1,64}$')
    synthetic: bool = False
    cases: list[Case] = Field(min_length=1, max_length=100)
    manifest: dict | None = None
    """由当前可见源生成的文档/图指纹；运行前后只核对，不自动更新金标。"""
    requires_fixture: bool = True

    @model_validator(mode='after')
    def unique_cases(self):
        if len({c.id for c in self.cases})!=len(self.cases):raise ValueError('case_id必须唯一')
        for case in self.cases:
            if case.expected.intent in ('kb','kb_then_web') and not self.requires_fixture:
                raise ValueError('知识库评测必须绑定fixture manifest')
        return self


class Score(BaseModel):
    name: str
    value: float | None = Field(default=None, ge=0, le=1)
    status: Literal['ok', 'skipped', 'failed', 'inconclusive'] = 'ok'
    comment: str = Field(default='', max_length=1000)


def score(name, value=None, status='ok', comment=''):
    return Score(name=name, value=value, status=status, comment=comment).model_dump()
