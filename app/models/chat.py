"""V13本人聊天记录，业务轮次保证问题/回答顺序，资料保存为当时快照。"""

from datetime import datetime
from sqlalchemy import BigInteger, Integer, String, Text, DateTime, ForeignKey, CheckConstraint, UniqueConstraint, Index, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from app.core.base import Base


class AiSession(Base):
    __tablename__ = "kh_ai_session"
    __table_args__ = (
        CheckConstraint("turn_count >= 0 AND turn_count <= 200", name="ck_ai_session_turn_count"),
        CheckConstraint("length(btrim(title)) > 0", name="ck_ai_session_title"),
        Index("idx_ai_session_user_updated", "user_id", "updated_at", "id"),
    )
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_user.id"), nullable=False)
    title: Mapped[str] = mapped_column(String(80), nullable=False)
    turn_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    """仅完成并提交的问答轮次，锁会话后分配下一号。"""
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class AiMessage(Base):
    __tablename__ = "kh_ai_message"
    __table_args__ = (
        CheckConstraint("role IN ('user','assistant')", name="ck_ai_message_role"),
        CheckConstraint("turn_no >= 1 AND turn_no <= 200", name="ck_ai_message_turn"),
        CheckConstraint("length(content) >= 1 AND length(content) <= 20000", name="ck_ai_message_content"),
        CheckConstraint("sources IS NULL OR jsonb_typeof(sources) = 'array'", name="ck_ai_message_sources"),
        UniqueConstraint("session_id", "turn_no", "role", name="uq_ai_message_turn_role"),
        Index("idx_ai_message_session_turn", "session_id", "turn_no"),
    )
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    session_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_ai_session.id", ondelete="CASCADE"), nullable=False)
    turn_no: Mapped[int] = mapped_column(Integer, nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    sources: Mapped[list | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    """服务端验证后的来源摘录历史快照，不按后来的原文状态追溯抹除。"""
    context_evidence: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    """V16模型上下文来源证据；旧记录NULL只供显示，不自动重送旧助手全文。"""
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
