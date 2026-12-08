from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel

from app.pipeline.search_document import SearchDocument, validate_document_id


class ReindexMessage(BaseModel):
    """按文档 ID 重建或删除向量索引；不携带正文快照。"""

    model_config = ConfigDict(
        alias_generator=to_camel, populate_by_name=True, extra="forbid",
    )

    task_id: UUID = Field(default_factory=uuid4, description="本次任务的 UUID")
    """用于日志关联，不自动提供任务去重能力。"""

    type: Literal["BY_DOC_IDS", "DELETE_BY_DOC_IDS"] = "BY_DOC_IDS"
    """V4 增加按文档 ID 删除所有向量块。"""

    document_ids: list[str] = Field(
        min_length=1, max_length=100, description="1 至 100 个 BIGINT 文档 ID 字符串",
    )
    """消费者根据这些 ID 读取处理时的数据库内容。"""

    @field_validator("document_ids")
    @classmethod
    def validate_document_ids(cls, values: list[str]) -> list[str]:
        """拒绝非法/重复 ID，保持大整数的字符串传输。"""
        for value in values:
            validate_document_id(value)
        if len(set(values)) != len(values):
            raise ValueError("文档 ID 不允许重复")
        return values


class SearchIndexMessage(BaseModel):
    """V10按ID读当前全文，兼容严格校验的旧V4快照消息。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")

    task_id: UUID = Field(default_factory=uuid4, description="Search 任务 UUID，仅用于追踪")
    type: Literal["INDEX", "DELETE"]
    document_id: str = Field(description="正 BIGINT 文档 ID 字符串")
    document: SearchDocument | None = Field(default=None, description="仅兼容旧INDEX；消费者不信任此快照作为数据源")

    _validate_id = field_validator("document_id")(validate_document_id)

    @model_validator(mode="after")
    def validate_snapshot(self) -> "SearchIndexMessage":
        """INDEX允许只带ID，旧快照须同文档；DELETE不能混带快照。"""
        if self.type == "INDEX":
            if self.document is not None and self.document.id != self.document_id:
                raise ValueError("旧INDEX快照必须属于同一文档")
        elif self.document is not None:
            raise ValueError("DELETE 不应携带文档快照")
        return self


class KgBuildMessage(BaseModel):
    """知识图谱重建与删除消息；BUILD_ALL 仅为消费合同，无新增触发 API。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")
    task_id: UUID = Field(default_factory=uuid4, description="KG 任务 UUID，仅供追踪")
    type: Literal["BUILD_ALL", "BUILD_BY_DOC_IDS", "DELETE_BY_DOC_IDS"]
    document_ids: list[str] | None = Field(default=None, max_length=100, description="指定任务需提供1至100个文档ID；BUILD_ALL省略")

    @model_validator(mode="after")
    def validate_ids(self):
        """拒绝坏ID、重复ID或将空的指定任务误解释为全量重建。"""
        if self.type == "BUILD_ALL":
            if self.document_ids is not None:
                raise ValueError("BUILD_ALL 不应携带 documentIds")
        else:
            if not self.document_ids:
                raise ValueError("指定文档任务需要 documentIds")
            ReindexMessage.validate_document_ids(self.document_ids)
        return self
