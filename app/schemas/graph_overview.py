"""图谱画布及统计契约，保持接口字段兼容，明确日期与统计口径。"""

from datetime import datetime, timezone
from typing import Literal
import re
from pydantic import AwareDatetime, Field, field_validator, model_validator
from app.schemas.query import QueryModel


class GraphOverviewQuery(QueryModel):
    """筛选画布文档/挂接实体；统计、热门、最近仍覆盖全部获准图来源。"""
    keyword: str | None = Field(default=None, max_length=500)
    entity_type: str | None = Field(default=None, max_length=100)
    from_: AwareDatetime | None = Field(default=None, alias="from", description="PG原文更新时间下界，含时区ISO时间")
    to: AwareDatetime | None = Field(default=None, description="PG原文更新时间上界，含时区ISO时间")
    doc_limit: int = Field(default=24, ge=1, le=80, description="文档与实体关键词合并后统一取最多这些文档")

    @field_validator("keyword", "entity_type")
    @classmethod
    def trim_optional(cls, value):
        return (value.strip() or None) if value is not None else None

    @field_validator("from_", "to", mode="before")
    @classmethod
    def iso_only(cls, value):
        """拒绝数字时间戳、日期、无时区值，确保按带时区的日期时间进行比较。"""
        if value is None or isinstance(value, datetime):
            return value
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})", value):
            raise ValueError("请使用包含时区的完整ISO时间")
        return value

    @field_validator("from_", "to")
    @classmethod
    def normalize_utc(cls, value):
        return value.astimezone(timezone.utc) if value is not None else None

    @field_validator("doc_limit", mode="before")
    @classmethod
    def integer_limit(cls, value):
        if type(value) is bool:
            raise ValueError("docLimit必须是整数")
        return value

    @model_validator(mode="after")
    def ordered_range(self):
        if self.from_ is not None and self.to is not None and self.from_ > self.to:
            raise ValueError("from不能晚于to")
        return self


class OverviewNode(QueryModel):
    """画布节点ID按类别加前缀；description只来自获准来源。"""
    id: str
    name: str
    kind: Literal["document", "entity", "tag"]
    type: str | None = None
    document_id: str | None = None
    updated_at: AwareDatetime | None = None
    description: str | None = None


class OverviewEdge(QueryModel):
    """按类型/端点/语义去重，两个端点必须存在于nodes。"""
    source: str
    target: str
    relation: str
    kind: Literal["mentions", "related", "tagged"]


class EntityTypeCount(QueryModel):
    """全部获准图来源的实体代表类型分布，每个实体只计一次。"""
    type: str
    count: int = Field(ge=0)


class OverviewStats(QueryModel):
    """node/edge/tag为画布数量；其余为全部获准当前图来源的统计。"""
    node_count: int = Field(ge=0)
    edge_count: int = Field(ge=0)
    document_count: int = Field(ge=0)
    entity_count: int = Field(ge=0)
    tag_count: int = Field(ge=0)
    mention_count: int = Field(ge=0)
    related_count: int = Field(ge=0)
    entity_types: list[EntityTypeCount]


class TopEntity(QueryModel):
    """degree是获准块提及次数，不是所有连边度数。"""
    name: str
    type: str | None
    degree: int = Field(ge=0)


class RecentNode(QueryModel):
    """最近更新的获准图文档，使用PG原文时间，不受画布筛选影响。"""
    id: str
    name: str
    kind: Literal["document"] = "document"
    updated_at: AwareDatetime | None


class GraphOverviewResponse(QueryModel):
    """图谱全景响应，不含块正文/内部revision/其它空间数据。"""
    nodes: list[OverviewNode]
    edges: list[OverviewEdge]
    stats: OverviewStats
    top_entities: list[TopEntity]
    recent_nodes: list[RecentNode]
    entity_types: list[str]
