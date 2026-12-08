"""云记忆范围与清理登记，不保存用户记忆正文；关闭代际不得重新查询。"""

from datetime import datetime
from sqlalchemy import String, BigInteger, DateTime, ForeignKey, CheckConstraint, Index, func, text
from sqlalchemy.orm import Mapped, mapped_column
from app.core.base import Base


class AiMemoryScope(Base):
    __tablename__ = "kh_ai_memory_scope"
    __table_args__ = (
        CheckConstraint("kind IN ('profile','session')", name="ck_ai_memory_kind"),
        CheckConstraint("state IN ('active','pending','cleaned')", name="ck_ai_memory_state"),
        CheckConstraint("(kind = 'profile' AND session_key = 'profile') OR (kind = 'session' AND session_key <> 'profile')", name="ck_ai_memory_key"),
        Index("uq_ai_memory_active", "user_id", "kind", "session_key", unique=True,
              postgresql_where=text("state = 'active'")),
        Index("idx_ai_memory_cleanup", "user_id", "state"),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_user.id"), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    session_key: Mapped[str] = mapped_column(String(32), nullable=False)
    """不做聊天级联外键：删聊天后仍需保存云清理范围。"""
    state: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'active'"))
    event_id: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class AiLocalMemoryScope(Base):
    """Separate generation ledger: cloud scopes and pending deletions stay intact."""
    __tablename__ = 'kh_ai_memory_scope_local'
    __table_args__ = (
        CheckConstraint("kind IN ('profile','session')", name='ck_ai_local_memory_kind'),
        CheckConstraint("state IN ('active','pending','cleaned')", name='ck_ai_local_memory_state'),
        CheckConstraint("(kind = 'profile' AND session_key = 'profile') OR (kind = 'session' AND session_key <> 'profile')", name='ck_ai_local_memory_key'),
        Index('uq_ai_local_memory_active', 'user_id', 'kind', 'session_key', unique=True,
              postgresql_where=text("state = 'active'")),
        Index('idx_ai_local_memory_cleanup', 'user_id', 'state'),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey('kh_user.id'), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    session_key: Mapped[str] = mapped_column(String(32), nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'active'"))
    event_id: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
