"""全文查询契约；严格校验BIGINT和ES分页窗口。"""

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel
from app.pipeline.search_document import validate_document_id


class QueryModel(BaseModel):
    """查询接口共用camelCase字段，未知参数明确拒绝。"""
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")


class SearchRequest(QueryModel):
    """全文搜索输入，限定页大小/窗口和可选关系ID。"""
    keyword: str = Field(strict=True, min_length=1, max_length=500, description="全文查询词")
    page: int = Field(default=1, strict=True, ge=1, description="页码，从1开始")
    page_size: int = Field(default=10, strict=True, ge=1, le=50, description="每页1至50项")
    category_id: str | None = Field(default=None, description="可选分类BIGINT字符串")
    author_id: str | None = Field(default=None, description="可选作者BIGINT字符串")

    @field_validator("keyword")
    @classmethod
    def nonblank(cls, value):
        if not value.strip():
            raise ValueError("keyword不能为空白")
        return value.strip()

    @field_validator("category_id", "author_id")
    @classmethod
    def optional_id(cls, value):
        return validate_document_id(value) if value is not None else value

    @model_validator(mode="after")
    def window(self):
        if self.page * self.page_size > 10000:
            raise ValueError("分页窗口最多10000项")
        return self


class GraphQuery(QueryModel):
    """实体列表/关系列表参数；默认和服务上限由各入口决定。"""
    type: str | None = Field(default=None, max_length=100, description="实体类型；edges不使用")
    limit: int | None = Field(default=None, ge=1, le=1000, description="nodes最大500，edges最大1000")


class GraphSearch(QueryModel):
    """图内关键词搜索参数，结果最多200条。"""
    keyword: str = Field(min_length=1, max_length=500, description="实体、文档、块关键词")
    limit: int = Field(default=50, ge=1, le=200)
    _nonblank = field_validator("keyword")(SearchRequest.nonblank.__func__)


class Highlights(QueryModel):
    """经过HTML编码的命中片段，服务只加入约定em标签。"""
    title: list[str]
    summary: list[str]
    content: list[str]


class SearchItem(QueryModel):
    """一条搜索命中，元数据来自核验的PG源，不回传整篇正文。"""
    id: str
    title: str
    summary: str | None
    category_id: str | None
    tags: str | None
    author_id: str | None
    team_id: str | None = None
    is_public: bool = False
    team_available: bool | None = None
    status: int
    publish_time: str | None
    score: float
    highlight: Highlights


class SearchResponse(QueryModel):
    """精确total和当前页来自同一次授权来源过滤后的检索。"""
    items: list[SearchItem]
    total: int
    page: int
    page_size: int


class GraphNode(QueryModel):
    """按名称共享的实体，说明和类型只取获准来源。"""
    id: str
    name: str
    type: str | None
    description: str | None


class GraphEdge(QueryModel):
    """获准来源支持的实体语义关系，同语义关系稳定去重。"""
    source: str
    target: str
    relation: str
    weight: float


class GraphHit(GraphNode):
    """实体/文档/块的明确字段集合，块正文只返回短snippet。"""
    label: str
    title: str | None = None
    heading: str | None = None
    document_id: str | None = None
    summary: str | None = None
    snippet: str | None = None
