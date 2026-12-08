"""审核请求/响应；BIGINT 对外继续使用十进制字符串。"""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator, model_validator
from pydantic.alias_generators import to_camel

from app.schemas.document import CreateDocumentRequest


class ReviewDecisionRequest(BaseModel):
    """当前审核身份来自请求字段，尚未接入 JWT 或角色鉴权。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")
    review_comment: str | None = Field(default=None, max_length=4000, description="驳回时必须非空")
    reviewer_id: str | None = Field(default=None, description="业务记录身份，不等于可信登录身份")
    reviewer_name: str | None = Field(default=None, max_length=255)

    @field_validator("reviewer_id")
    @classmethod
    def validate_reviewer(cls, value: str | None) -> str | None:
        """复用项目 BIGINT 校验，并要求正整数。"""
        value = CreateDocumentRequest.validate_bigint_id(value)
        if value is not None and int(value) <= 0:
            raise ValueError("reviewerId must be positive")
        return value


class RejectReviewRequest(ReviewDecisionRequest):
    """驳回意见必填，空格不算有效意见。"""

    @model_validator(mode="after")
    def require_comment(self):
        if not self.review_comment or not self.review_comment.strip():
            raise ValueError("驳回意见不能为空")
        self.review_comment = self.review_comment.strip()
        return self


class QueryReviewTasksRequest(BaseModel):
    """待办默认 pending；已处理记录按审核结果筛选。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")
    status: Literal["pending", "approved", "rejected"] = "pending"
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=20, ge=1, le=100)


class ReviewResponse(BaseModel):
    """历史流水；NULL 结果也可能属于已删除文档，是否有效由待办查询判断。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, from_attributes=True)
    id: int
    document_id: int
    reviewer_id: int | None = None
    reviewer_name: str | None = None
    review_result: int | None = None
    review_comment: str | None = None
    before_status: int
    source_version: int
    reviewed_at: datetime | None = None
    created_at: datetime

    @field_serializer("id", "document_id", "reviewer_id")
    def serialize_id(self, value: int | None) -> str | None:
        return None if value is None else str(value)


class ReviewListResponse(BaseModel):
    """分页审核工作台响应。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)
    items: list[ReviewResponse]
    total: int
    page: int
    page_size: int
