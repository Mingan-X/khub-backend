"""会话数据契约与严格ID/标题校验，内部轮次不作为客户端可写字段。"""

from datetime import datetime
from typing import Literal
from pydantic import ConfigDict, Field, field_serializer, field_validator
from app.schemas.ai import AiModel, ChatSource, Source


class SessionCreate(AiModel):
    title: str | None = Field(default=None, max_length=80)

    @field_validator("title")
    @classmethod
    def clean(cls, value):
        if value is not None and any(c in value for c in "\x00\r\n"):
            raise ValueError("标题不能含控制字符")
        return (value.strip() or None) if value is not None else None


class SessionRename(AiModel):
    title: str = Field(min_length=1, max_length=80)

    @field_validator("title")
    @classmethod
    def nonblank(cls, value):
        result = SessionCreate.clean(value)
        if result is None:
            raise ValueError("标题不能为空白")
        return result


class SessionQuery(AiModel):
    page: int = Field(default=1, ge=1, le=10000)
    page_size: int = Field(default=20, ge=1, le=100)


class SessionResponse(AiModel):
    model_config = ConfigDict(**AiModel.model_config, from_attributes=True)
    id: int
    title: str
    created_at: datetime
    updated_at: datetime

    @field_serializer("id")
    def id_string(self, value):
        return str(value)


class SessionPage(AiModel):
    items: list[SessionResponse]
    total: int
    page: int
    page_size: int


class MessageResponse(AiModel):
    model_config = ConfigDict(**AiModel.model_config, from_attributes=True)
    id: int
    session_id: int
    role: Literal["user", "assistant"]
    content: str
    sources: list[Source] | None
    created_at: datetime

    @field_serializer("id", "session_id")
    def id_string(self, value):
        return str(value)
