"""协作API输入，拒绝NUL、空白业务文本与不合法BIGINT。"""
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel


class Body(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra='forbid')

    @field_validator('*')
    @classmethod
    def nul(cls, value):
        if isinstance(value, str) and '\x00' in value: raise ValueError('不能包含NUL字符')
        return value


class CategoryCreate(Body):
    name: str = Field(min_length=1, max_length=100)
    parent_id: str = '0'
    sort: int = Field(default=0, ge=0, le=9999)
    description: str | None = Field(default=None, max_length=500)

    @field_validator('name')
    @classmethod
    def name_trim(cls, v):
        if v is None: return None
        if not v.strip(): raise ValueError('名称不能为空')
        return v.strip()

    @field_validator('parent_id')
    @classmethod
    def ident(cls, v):
        if v is None: return None
        if not v.isascii() or not v.isdigit() or not 0 <= int(v) < 2**63: raise ValueError('无效ID')
        return v

    @field_validator('description')
    @classmethod
    def description_trim(cls,v):return v.strip() or None if v is not None else None


class CategoryUpdate(CategoryCreate):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    parent_id: str | None = None
    sort: int | None = Field(default=None, ge=0, le=9999)

    @model_validator(mode='after')
    def reject_null(self):
        if any(getattr(self,k) is None for k in self.model_fields_set & {'name','parent_id','sort'}): raise ValueError('该字段不能为null')
        return self


class CommentCreate(Body):
    content: str = Field(min_length=1, max_length=2000)
    parent_id: str | None = None

    @field_validator('content')
    @classmethod
    def nonempty(cls,v):
        if not v.strip(): raise ValueError('评论不能为空')
        return v.strip()

    @field_validator('parent_id')
    @classmethod
    def parent(cls,v): return None if v is None else CategoryCreate.ident(v)


class ShareCreate(Body):
    password: str | None = Field(default=None, max_length=32)
    expire_days: int | None = Field(default=7, ge=1, le=365)
    permanent: bool = False

    @model_validator(mode='after')
    def expiry(self):
        if not self.permanent and self.expire_days is None: self.expire_days=7
        return self


class ShareAccess(Body):
    password: str | None = Field(default=None, max_length=32)


class Broadcast(Body):
    title: str = Field(min_length=1,max_length=100)
    content: str = Field(min_length=1,max_length=2000)
    scope: Literal['selected','all'] = 'selected'
    user_ids: list[str] = Field(default_factory=list,max_length=500)

    @model_validator(mode='after')
    def valid(self):
        self.title=self.title.strip(); self.content=self.content.strip()
        if not self.title or not self.content: raise ValueError('标题和内容不能为空')
        if self.scope=='selected' and not self.user_ids: raise ValueError('请选择收件人')
        if self.scope=='all' and self.user_ids: raise ValueError('全体模式不能另传收件人')
        self.user_ids=list(dict.fromkeys(CategoryCreate.ident(v) for v in self.user_ids))
        return self
