"""每次提审一条流水；NULL 未结案、1 通过、2 驳回，活跃待办另查文档状态。"""

from datetime import datetime
from enum import IntEnum

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Index, SmallInteger, String, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.base import Base


class ReviewResult(IntEnum):
    """保留审核结果枚举值；删除不伪造审核结果。"""

    Approved = 1
    Rejected = 2


class DocumentReview(Base):
    """审核记录和文档状态在同一 PG 事务中变化；不保存完整正文副本。"""

    __tablename__ = "kh_document_review"
    __table_args__ = (
        CheckConstraint("review_result IS NULL OR review_result IN (1, 2)", name="ck_review_result"),
        CheckConstraint("before_status IN (0, 1, 2)", name="ck_review_before_status"),
        CheckConstraint("source_version >= 1", name="ck_review_source_version"),
        CheckConstraint("(review_result IS NULL) = (reviewed_at IS NULL)", name="ck_review_decision_time"),
        Index("ix_review_document", "document_id"),
        Index("ix_review_created", "created_at", "id"),
        Index("uq_review_one_pending", "document_id", unique=True,
              postgresql_where=text("review_result IS NULL")),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    document_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reviewer_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    reviewer_name: Mapped[str | None] = mapped_column(String, nullable=True)
    review_result: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    review_comment: Mapped[str | None] = mapped_column(String, nullable=True)
    before_status: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False)
    """提审时 Mongo 正文版本，批准前复核；不是完整版本管理。"""
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), nullable=False)
