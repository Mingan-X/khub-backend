"""AI SDK transport请求：只接受当前一条用户文本，历史不作为模型输入。"""

from typing import Literal
from pydantic import Field, field_validator
from app.schemas.ai import AiModel, question
from app.pipeline.search_document import validate_document_id


class TextPart(AiModel):
    type: Literal["text"]
    text: str = Field(strict=True, min_length=1, max_length=2000)
    _question = field_validator("text")(question)


class UserMessage(AiModel):
    id: str = Field(min_length=1, max_length=100)
    role: Literal["user"]
    parts: list[TextPart] = Field(min_length=1, max_length=1)


class ChatStreamRequest(AiModel):
    """使用 messages 消息契约，拒绝客户端工具/助手历史与再生触发。"""
    messages: list[UserMessage] = Field(min_length=1, max_length=1)
    session_id: str | None = None
    top_k: int = Field(default=5, strict=True, ge=1, le=10)
    id: str | None = Field(default=None, max_length=100)
    trigger: Literal["submit-message"] | None = None
    message_id: str | None = Field(default=None, max_length=100)
    _session = field_validator("session_id")(lambda value: validate_document_id(value) if value is not None else None)

    @property
    def question(self):
        return self.messages[0].parts[0].text
