"""全文模型独立于V4消息预览兼容模型；全文只从可信仓储读取。"""

from pydantic import Field, field_validator
from app.pipeline.search_document import SearchDocument, build_search_document
from app.services.query_scope import source_key


class FullTextDocument(SearchDocument):
    """一篇全文一条ES记录；sourceKey绑定PG发布代，bodyVersion供排查。"""

    content: str = Field(strict=True, description="Mongo稳定源正文全文，不含临时签名URL")
    source_key: str = Field(pattern=r"^[0-9a-f]{64}$", description="当前PG发布元数据校验键")
    body_version: int = Field(strict=True, ge=1, description="写入时经过二次核验的Mongo正文版本")

    @field_validator("content")
    @classmethod
    def validate_preview(cls, value):
        """覆盖旧预览长度验证；全文禁止空白，不做1000单位截断。"""
        if not value.strip():
            raise ValueError("发布全文不能为空白")
        return value


def build_fulltext_document(doc, content, version):
    """复用元数据规范化；旧预览仅作字段组装，最终content换成完整源文。"""
    values = build_search_document(doc, content).model_dump()
    values.update(content=content, source_key=source_key(doc), body_version=version)
    return FullTextDocument(**values)
