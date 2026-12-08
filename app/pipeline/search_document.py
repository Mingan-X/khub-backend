"""文档全文搜索快照：保持 camelCase 字段与正文前缀，不携带临时图片 URL。"""

import re
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel

from app.models.document import Document


DATABASE_TIMEZONE = ZoneInfo("Asia/Shanghai")
CONTENT_PREVIEW_UNITS = 1000


def validate_document_id(value: str) -> str:
    """保留前端 BIGINT 精度，拒绝前导零、非 ASCII 及越界 ID。"""
    if (not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", value)
            or int(value) > 2**63 - 1):
        raise ValueError("文档 ID 必须是正 BIGINT 字符串")
    return value


def utc_time(value: datetime | None) -> datetime | None:
    """无时区 PG 列沿用上海会话约定；输出 UTC，不改存量时间。"""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=DATABASE_TIMEZONE)
    return value.astimezone(timezone.utc)


def content_preview(content: str | None) -> str | None:
    """最多 1000 个 UTF-16 单位；边界不保留无法编码的半个 emoji。"""
    if not content:
        return None
    return content.encode("utf-16-le")[:CONTENT_PREVIEW_UNITS * 2].decode("utf-16-le", errors="ignore")


class SearchDocument(BaseModel):
    """一篇一条的搜索快照；正文仅前缀，不是全文或 RAG 向量块。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid", frozen=True)

    id: str = Field(description="与 ES _id 相同的文档 ID")
    title: str = Field(strict=True, description="发布时标题")
    summary: str | None = Field(strict=True, description="发布时摘要，缺省为 null")
    content: str | None = Field(strict=True, description="源正文前 1000 个 UTF-16 单位")
    category_id: str | None
    tags: str | None = Field(strict=True, description="逗号分隔的标签；保持原字符串")
    status: int = Field(strict=True, ge=1, le=1, description="INDEX 快照只接受 Published=1")
    is_public: bool = Field(strict=True, description="公开标记，不等同于已实现授权过滤")
    view_count: int = Field(strict=True, ge=0)
    like_count: int = Field(strict=True, ge=0)
    comment_count: int = Field(strict=True, ge=0)
    author_id: str | None
    publish_time: datetime
    created_at: datetime
    updated_at: datetime

    _validate_id = field_validator("id")(validate_document_id)

    @field_validator("category_id", "author_id")
    @classmethod
    def validate_optional_id(cls, value: str | None) -> str | None:
        """可空关系 ID 仍须遵守 BIGINT 字符串约定。"""
        return None if value is None else validate_document_id(value)

    @field_validator("publish_time", "created_at", "updated_at")
    @classmethod
    def validate_time(cls, value: datetime) -> datetime:
        """线上消息必须带时区，避免消费机的本地时区影响比较。"""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("快照时间必须包含时区")
        return value.astimezone(timezone.utc)

    @field_validator("content")
    @classmethod
    def validate_preview(cls, value: str | None) -> str | None:
        """消费者拒绝未截断正文；不在落库时悄悄裁剪坏消息。"""
        if value is not None and len(value.encode("utf-16-le")) > CONTENT_PREVIEW_UNITS * 2:
            raise ValueError("正文快照超过 1000 个 UTF-16 单位")
        return value


def build_search_document(doc: Document, content: str | None) -> SearchDocument:
    """从已 flush/refresh 的 PG 对象和稳定源文构造脱离 ORM 的快照。"""
    return SearchDocument(
        id=str(doc.id), title=doc.title, summary=doc.summary, content=content_preview(content),
        category_id=None if doc.category_id is None else str(doc.category_id), tags=doc.tags,
        status=int(doc.status), is_public=doc.is_public, view_count=doc.view_count,
        like_count=doc.like_count, comment_count=doc.comment_count,
        author_id=None if doc.author_id is None else str(doc.author_id),
        publish_time=utc_time(doc.publish_time), created_at=utc_time(doc.created_at),
        updated_at=utc_time(doc.updated_at),
    )
