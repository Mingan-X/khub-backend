from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel

from app.models.document_status import DocumentStatus


class _PipelineModel(BaseModel):
    """别名，拒绝额外字段，禁止属性重新赋值。"""

    model_config = ConfigDict(
        alias_generator=to_camel, populate_by_name=True, extra="forbid", frozen=True,
    )


class PipelineDocument(_PipelineModel):
    """分块输入；由数据库元数据和源正文组成，不负责读取数据库。"""

    id: str = Field(pattern=r"^[1-9][0-9]{0,18}$", description="正 BIGINT 文档 ID 字符串")
    title: str = Field(min_length=1, max_length=255, description="文档标题")
    content: str = Field(description="源 Markdown；空白输入可返回空块列表")
    summary: str | None = Field(default=None, description="源元数据摘要，用于 V5 图文档节点")
    status: DocumentStatus = Field(description="源文档的当前业务状态")
    is_public: bool = Field(default=False, description="文档公开范围，分块时原样传递")
    category_id: str | None = None
    author_id: str | None = None
    team_id: str | None = None
    publish_time: datetime | None = None

    @field_validator("id")
    @classmethod
    def validate_document_id(cls, value: str) -> str:
        """正则检查格式后，再检查 BIGINT 上界。"""
        if int(value) > 2**63 - 1:
            raise ValueError("文档 ID 超出 BIGINT 范围")
        return value


class DocumentChunk(_PipelineModel):
    """可独立检索的文本块；分块阶段尚无向量。"""

    chunk_id: str = Field(pattern=r"^[0-9a-f]{64}$", description="由文档 ID 和块序号生成的 SHA-256")
    document_id: str = Field(description="关联原文档的 ID 字符串")
    document_title: str = Field(description="原文档标题，供检索展示")
    content: str = Field(min_length=1, description="包含章节前缀的最终块正文")
    heading: str | None = Field(default=None, description="顶层 ATX 章节标题，无标题时为null")
    chunk_index: int = Field(ge=0, description="从0开始的块序号")
    total_chunks: int = Field(ge=1, description="本次文档分块的总数")
    category_id: str | None = None
    author_id: str | None = None
    team_id: str | None = None
    doc_status: DocumentStatus
    is_public: bool = Field(default=False, description="索引权限元数据；不代表已实施检索授权")
    publish_time: datetime | None = None
    embedding: tuple[float, ...] | None = Field(default=None, description="后续向量化阶段填充")
