from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import (
  BaseModel,
  ConfigDict,
  Field,
  field_serializer,
  field_validator,
  model_validator,
)
from pydantic.alias_generators import to_camel

from app.models.document_status import DocumentStatus
from app.parsers.formats import UPLOAD_CONTENT_TYPES
from re import fullmatch
from fastapi import UploadFile

# 请求和响应都用 camelCase
_API_CONFIG = ConfigDict(
    alias_generator=to_camel,
    populate_by_name=True,
)


class CreateDocumentRequest(BaseModel):
    """创建文档请求。"""

    model_config = ConfigDict(
        **_API_CONFIG,
        extra="forbid",
    )

    title: str = Field(min_length=1, max_length=255)
    content: str = Field(min_length=1)

    summary: str | None = None
    category_id: str | None = None
    team_id: str | None = None
    author_id: str | None = None
    cover_image: str | None = None
    tags: str | None = None
    status: DocumentStatus | None = None
    remark: str | None = None
    is_public: bool | None = None
    create_by: str | None = None

    @field_validator('title','content','summary')
    @classmethod
    def no_nul(cls,value):
        if isinstance(value,str) and '\x00' in value: raise ValueError('不能包含NUL字符')
        return value

    @field_validator("category_id", "team_id", "author_id", "create_by")
    @classmethod
    def validate_bigint_id(cls, value: str | None) -> str | None:
        if value is None:
            return None

        if fullmatch(r"[0-9]+", value) is None:
            raise ValueError("ID must be a decimal digit string")

        if int(value) > 2**63 - 1:
            raise ValueError("ID exceeds the BIGINT range")

        return value

class UpdateDocumentRequest(BaseModel):
    """文档元数据局部修改。

    省略字段：保留原值。
    可空字段显式传null：清空原值。
    文档局部修改，包含元数据与正文
    """

    model_config = ConfigDict(**_API_CONFIG, extra="forbid")


    content: str | None = Field(
        default=None,
        description="省略表示不修改正文；空字符串表示清空；不接受null",
    )
    """可省略的 Markdown 正文；显式提供时必须是字符串。"""

    title: str | None = Field(default=None, min_length=1, max_length=255)
    """标题可省略，但显式提供时不能是空字符串或null。"""

    summary: str | None = None
    """摘要；显式传null表示清空。"""

    category_id: str | None = None
    """分类ID字符串；null表示取消分类关联。"""

    team_id: str | None = None
    """团队ID字符串；null表示取消团队关联。"""

    author_id: str | None = None
    """作者ID字符串。"""

    cover_image: str | None = None
    """封面地址；null表示清空。"""

    tags: str | None = None
    """标签字符串；null表示清空。"""

    status: DocumentStatus | None = None
    """目标状态；可省略，但不能显式为null。"""

    remark: str | None = None
    """备注；null表示清空。"""

    is_public: bool | None = None
    """公开标记；可省略，显式False有效，null非法。"""

    update_by: str | None = None
    """本次更新人的ID；兼容现有请求字段。"""

    @field_validator('title','content','summary')
    @classmethod
    def no_nul(cls,value):
        if isinstance(value,str) and '\x00' in value: raise ValueError('不能包含NUL字符')
        return value

    @field_validator("category_id", "team_id", "author_id", "update_by")
    @classmethod
    def validate_bigint_id(cls, value: str | None) -> str | None:
        """复用已有的数字字符串及BIGINT范围校验。"""
        return CreateDocumentRequest.validate_bigint_id(value)

    @model_validator(mode="after")
    def reject_null_for_required_columns(self) -> "UpdateDocumentRequest":
        """整个请求校验后，拒绝向数据库非空列明确传null。"""
        for name in ("title", "content", "status", "is_public"):
            if name in self.model_fields_set and getattr(self, name) is None:
                raise ValueError(f"{name} cannot be null")
        return self

class DocumentResponse(BaseModel):
    """文档响应。id 等 BIGINT 字段序列化成字符串，避免 JS 丢精度。"""

    model_config = ConfigDict(
        **_API_CONFIG,
        from_attributes=True,
    )

    id: int
    title: str
    content_id: str
    category_name: str | None = None
    liked: bool = False
    favorited: bool = False

    summary: str | None = None
    category_id: int | None = None
    team_id: int | None = None
    team_available: bool | None = Field(default=None, description="当前关联团队是否启用且未删除，仅展示不授予权限")
    author_id: int | None = None
    cover_image: str | None = None
    tags: str | None = None
    status: int = 0
    remark: str | None = None

    view_count: int = 0
    like_count: int = 0
    comment_count: int = 0
    favourite_count: int = 0
    word_count: int = 0

    publish_time: datetime | None = None
    is_public: bool = False
    created_at: datetime | None = None
    updated_at: datetime | None = None
    create_by: int | None = None
    update_by: int | None = None

    content: str = ""
    source_content: str = Field(
        default="",
        description="编辑用源正文，图片使用稳定资源 ID",
    )

    @field_serializer(
        "id",
        "category_id",
        "team_id",
        "author_id",
        "create_by",
        "update_by",
    )
    def serialize_bigint(self, value: int | None) -> str | None:
        return None if value is None else str(value)

class PublishDocumentResponse(DocumentResponse):
    """已提交的发布结果，以及本次索引任务的投递确认结果。"""
    visibility_sync: dict[str, str] | None = Field(default=None, description="仅可见性同步：synced/unconfirmed/not-required")

    index_task_id: UUID | None = Field(default=None, description="真正发布才生成 UUID；待审为null")
    """任务 ID 当前未持久化为可查询任务记录。"""

    index_task_status: Literal["queued", "unconfirmed"] | None = Field(
        default=None,
        description="queued=broker确认投递；unconfirmed=未取得确认，均不代表索引完成",
    )
    """未确认可能是投递失败，也可能是确认响应丢失。"""

    index_task_error: str | None = Field(
        default=None, description="未确认时的脱敏原因；确认成功时为null",
    )
    search_task_id: UUID | None = Field(default=None, description="V4 Search 任务 UUID，仅供追踪")
    search_task_status: Literal["queued", "unconfirmed"] | None = Field(
        default=None, description="Search 的独立 broker 确认结果；未投递为null",
    )
    search_task_error: str | None = Field(default=None, description="Search 未确认时的脱敏原因")
    kg_task_id: UUID | None = Field(default=None, description="V5 KG 任务 UUID，仅供追踪")
    kg_task_status: Literal["queued", "unconfirmed"] | None = Field(
        default=None, description="KG 独立 broker 确认；未投递为null")
    kg_task_error: str | None = Field(default=None, description="KG 未确认时的脱敏原因")
    cleanup_tasks: dict[str, dict[str, str | None]] | None = Field(
        default=None, description="下架/已发布提审的三路清理确认；不冒充建索引任务",
    )


class QueryDocumentRequest(BaseModel):
    """文档列表查询参数；未提供的筛选字段表示不限制该条件。"""

    mine: bool = False
    model_config = ConfigDict(**_API_CONFIG, extra="forbid")

    page: int = Field(default=1, ge=1, description="页码，从1开始")
    """当前页码，从1开始。"""

    page_size: int = Field(
        default=20, ge=1, le=100, description="每页条数，最多100条"
    )
    """每页条数；URL参数名为pageSize。"""

    title: str | None = None
    """标题包含匹配，不区分大小写。"""

    status: DocumentStatus | None = None
    """文档状态：0草稿、1已发布、2已归档、3待审；None表示不过滤。"""

    category_id: int | None = Field(default=None, ge=0, le=2**63 - 1)
    """仅查询属于该分类的文档；URL参数名为categoryId。"""

    team_id: int | None = Field(default=None, ge=0, le=2**63 - 1)
    """仅查询属于该团队的文档；URL参数名为teamId。"""

    author_id: int | None = Field(default=None, ge=0, le=2**63 - 1)
    """仅查询该作者的文档；URL参数名为authorId。"""

class DocumentListResponse(BaseModel):
    """分页响应：当前页记录、筛选后总数及当前分页参数。"""

    model_config = _API_CONFIG

    items: list[DocumentResponse]
    """当前页文档，可能为空列表。"""

    total: int
    """符合筛选条件的总数，不是当前页条数。"""

    page: int
    """当前页码。"""

    page_size: int
    """每页条数；JSON中输出为pageSize。"""

class DeleteDocumentResponse(BaseModel):
    """软删除成功响应；数据库行保留，ID以字符串输出。"""

    id: int = Field(description="已标记为删除的文档ID")
    """文档主键；内部为整数，输出为字符串以保护前端精度。"""

    deleted: bool = Field(default=True, description="是否已标记删除")
    """删除成功时为True。"""

    @field_serializer("id")
    def serialize_id(self, value: int) -> str:
        """将BIGINT主键序列化为十进制字符串。"""
        return str(value)

class UploadParseRequest(BaseModel):
    """上传文件与可选表单元数据。"""

    model_config = ConfigDict(**_API_CONFIG, extra="forbid")

    file: UploadFile = Field(
        description=(
            "支持 " + ", ".join(UPLOAD_CONTENT_TYPES)
            + "；TXT/MD 须为 UTF-8，其他格式调用 MinerU；业务读取上限 2 MiB"
        ),
    )
    """由 FastAPI 接收的文件对象，不是服务器文件路径。"""

    category_id: str | None = Field(
        default=None, description="分类 ID 字符串",
    )
    team_id: str | None = Field(
        default=None, description="团队 ID 字符串",
    )
    author_id: str | None = Field(
        default=None, description="作者 ID 字符串",
    )
    create_by: str | None = Field(
        default=None, description="创建人 ID 字符串",
    )
    tags: str | None = Field(
        default=None, description="标签字符串",
    )
    remark: str | None = Field(
        default=None, description="备注",
    )
    is_public: bool = Field(
        default=False, description="是否公开，默认 false",
    )

    @field_validator("category_id", "team_id", "author_id", "create_by")
    @classmethod
    def validate_bigint_id(cls, value: str | None) -> str | None:
        """沿用创建请求的数字字符串及 BIGINT 范围检查。"""
        return CreateDocumentRequest.validate_bigint_id(value)


class UploadParseResponse(BaseModel):
    """上传并创建草稿的结果；完整正文通过详情接口读取。"""

    model_config = _API_CONFIG

    document_id: int = Field(
        description="新建文档 ID，输出为字符串",
    )
    title: str = Field(description="根据文件名生成的标题")
    file_size: int = Field(description="原文件字节数，包含可能存在的 BOM")
    file_extension: str = Field(description="不带点的小写扩展名")
    content_length: int = Field(description="正文的 Python 字符数")
    content_preview: str = Field(description="正文前 200 个字符")
    file_url: str | None = Field(
        default=None,
        description="原文件的临时下载链接，过期后需要重新签发",
    )
    status: DocumentStatus = Field(
        default=DocumentStatus.Draft,
        description="新文档为草稿",
    )

    @field_serializer("document_id")
    def serialize_document_id(self, value: int) -> str:
        """保护前端传输中的 BIGINT 精度。"""
        return str(value)
