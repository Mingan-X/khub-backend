"""检索与回答数据契约，服务端编号和源文标识不由模型生成。"""

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel
from typing import Literal
from app.pipeline.search_document import validate_document_id


class AiModel(BaseModel):
    """camelCase、拒绝未知字段；响应对象冻结防异步处理中意外改写。"""
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid", frozen=True)


def question(value):
    """严格非空文本，长度由请求字段约束；去除问题首尾空白。"""
    if not value.strip():
        raise ValueError("问题不能为空白")
    return value.strip()


class RagSearchRequest(AiModel):
    """只返回检索块，仍可能调用问题Embedding及精排模型。"""
    query: str = Field(strict=True, min_length=1, max_length=2000, description="检索问题")
    top_k: int = Field(default=5, strict=True, ge=1, le=20, description="精排后返回条数")
    _question = field_validator("query")(question)


class ChatRequest(AiModel):
    """本人会话问答；历史由服务端读取并核验证据，不信任客户端拼接历史。"""
    session_id: str | None = Field(default=None, description="本人已有会话；省略成功后新建")
    content: str = Field(strict=True, min_length=1, max_length=2000, description="用户问题")
    top_k: int = Field(default=5, strict=True, ge=1, le=10, description="回答使用的最多资料块数")
    _question = field_validator("content")(question)

    @field_validator("session_id")
    @classmethod
    def valid_session(cls, value):
        return validate_document_id(value) if value is not None else None


class ChunkHit(AiModel):
    """已核验的当前块；score为当前排序阶段得分，两个原始分数独立保留。"""
    chunk_id: str = Field(pattern=r"^[0-9a-f]{64}$", description="稳定块ID")
    document_id: str = Field(description="当前可读文档BIGINT字符串")
    document_title: str = Field(strict=True, min_length=1)
    content: str = Field(strict=True, min_length=1, description="获授权的当前块正文，不是整篇文档")
    heading: str | None
    score: float = Field(allow_inf_nan=False)
    bm25_score: float = Field(default=0, allow_inf_nan=False)
    vector_score: float = Field(default=0, allow_inf_nan=False)
    _id = field_validator("document_id")(validate_document_id)


class ChatSource(AiModel):
    """实际有效引用的资料摘录，编号对应模型输入中的服务端资料编号。"""
    index: int = Field(ge=1)
    document_id: str
    document_title: str
    heading: str | None
    excerpt: str = Field(description="最多200个Python字符，长文本再加省略号")
    score: float = Field(allow_inf_nan=False)


class GraphSource(AiModel):
    """图谱抽取来源，使用[Gindex]，不伪造文档检索得分。"""
    kind: Literal['graph'] = 'graph'
    index: int = Field(ge=1, le=16)
    document_id: str
    document_title: str
    heading: str | None = None
    excerpt: str = Field(max_length=1000)
    chunk_ids: list[str] = Field(min_length=1, max_length=160)
    _id = field_validator('document_id')(validate_document_id)


Source = ChatSource | GraphSource


class ChatResponse(AiModel):
    """回答及实际引用来源；无有效资料或固定不足提示时sources为空。"""
    answer: str
    sources: list[Source]
    session_id: str | None = None
