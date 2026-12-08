from enum import IntEnum

class DocumentStatus(IntEnum):
    """文档状态，值与 kh_document.status 一致。"""

    Draft = 0
    Published = 1
    Archived = 2
    PendingReview = 3


# 这些字段影响 RAG/Search/KG；修改已发布稿之前必须先下架。
REVIEW_PROTECTED_FIELDS = frozenset({
    "content", "title", "summary", "tags", "category_id", "team_id",
    "author_id", "is_public",
})
