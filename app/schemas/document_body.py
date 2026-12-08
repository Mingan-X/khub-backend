"""HTTP 请求禁止指定身份；保留内部业务模型用于受信任任务与历史测试。"""

from pydantic import model_validator
from app.schemas.document import CreateDocumentRequest, UpdateDocumentRequest, UploadParseRequest
from app.schemas.review import ReviewDecisionRequest, RejectReviewRequest
from typing import ClassVar
from pydantic.alias_generators import to_camel


class IdentitySchema:
    """内部身份字段不出现在公开请求 schema；验证器仍拒绝显式输入。"""
    identity_fields: ClassVar[tuple[str, ...]] = ()

    @classmethod
    def __get_pydantic_json_schema__(cls, core_schema, handler):
        schema = handler(core_schema)
        for field in cls.identity_fields:
            for key in (field, to_camel(field)):
                schema.get("properties", {}).pop(key, None)
        return schema


def reject_identity(payload, fields):
    """即使显式传 null 也拒绝；支持别名与 Python 字段名两种输入。"""
    if payload.model_fields_set.intersection(fields):
        raise ValueError("身份字段由登录用户确定，不能在请求中指定")
    return payload


class CreateDocumentBody(IdentitySchema, CreateDocumentRequest):
    identity_fields: ClassVar[tuple[str, ...]] = ("author_id", "create_by")
    @model_validator(mode="after")
    def identity(self):
        return reject_identity(self, {"author_id", "create_by"})


class UpdateDocumentBody(IdentitySchema, UpdateDocumentRequest):
    identity_fields: ClassVar[tuple[str, ...]] = ("author_id", "update_by")
    @model_validator(mode="after")
    def identity(self):
        return reject_identity(self, {"author_id", "update_by"})


class UploadDocumentBody(IdentitySchema, UploadParseRequest):
    identity_fields: ClassVar[tuple[str, ...]] = ("author_id", "create_by")
    @model_validator(mode="after")
    def identity(self):
        return reject_identity(self, {"author_id", "create_by"})


class ReviewDecisionBody(IdentitySchema, ReviewDecisionRequest):
    identity_fields: ClassVar[tuple[str, ...]] = ("reviewer_id", "reviewer_name")
    @model_validator(mode="after")
    def identity(self):
        return reject_identity(self, {"reviewer_id", "reviewer_name"})


class RejectReviewBody(IdentitySchema, RejectReviewRequest):
    identity_fields: ClassVar[tuple[str, ...]] = ("reviewer_id", "reviewer_name")
    @model_validator(mode="after")
    def identity(self):
        return reject_identity(self, {"reviewer_id", "reviewer_name"})
