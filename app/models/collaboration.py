"""V21协作数据；正文历史使用稳定源文，操作表仅协调本次跨库变更。"""
from datetime import datetime
from sqlalchemy import BigInteger, Boolean, Integer, String, Text, DateTime, JSON, UniqueConstraint, Index, CheckConstraint, func, text
from sqlalchemy.orm import Mapped, mapped_column
from app.core.base import Base


class Identity:
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Category(Identity, Base):
    __tablename__ = 'kh_category'
    name: Mapped[str] = mapped_column(String(100))
    parent_id: Mapped[int] = mapped_column(BigInteger, server_default='0', index=True)
    sort: Mapped[int] = mapped_column(Integer, server_default='0')
    description: Mapped[str | None] = mapped_column(String(500))
    deleted: Mapped[bool] = mapped_column(Boolean, server_default=text('false'))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class Comment(Identity, Base):
    __tablename__ = 'kh_comment'
    document_id: Mapped[int] = mapped_column(BigInteger, index=True)
    user_id: Mapped[int] = mapped_column(BigInteger)
    user_name: Mapped[str] = mapped_column(String(50))
    content: Mapped[str] = mapped_column(String(2000))
    parent_id: Mapped[int | None] = mapped_column(BigInteger)
    deleted: Mapped[bool] = mapped_column(Boolean, server_default=text('false'))


class DocumentLike(Identity, Base):
    __tablename__ = 'kh_document_like'
    __table_args__ = (UniqueConstraint('document_id', 'user_id'),)
    document_id: Mapped[int] = mapped_column(BigInteger)
    user_id: Mapped[int] = mapped_column(BigInteger)


class DocumentFavorite(Identity, Base):
    __tablename__ = 'kh_document_favorite'
    __table_args__ = (UniqueConstraint('document_id', 'user_id'),)
    document_id: Mapped[int] = mapped_column(BigInteger)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)


class DocumentShare(Identity, Base):
    __tablename__ = 'kh_document_share'
    document_id: Mapped[int] = mapped_column(BigInteger, index=True)
    token: Mapped[str] = mapped_column(String(64), unique=True)
    created_by: Mapped[int] = mapped_column(BigInteger)
    expire_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked: Mapped[bool] = mapped_column(Boolean, server_default=text('false'))
    password_hash: Mapped[str | None] = mapped_column(String(255))
    source_key: Mapped[str] = mapped_column(String(64))


class DocumentVersion(Identity, Base):
    __tablename__ = 'kh_document_version'
    __table_args__ = (UniqueConstraint('document_id', 'version'), CheckConstraint('version > 0', name='ck_version_positive'))
    document_id: Mapped[int] = mapped_column(BigInteger, index=True)
    version: Mapped[int] = mapped_column(Integer)
    title: Mapped[str] = mapped_column(Text)
    content: Mapped[str] = mapped_column(Text)
    summary: Mapped[str | None] = mapped_column(Text)
    word_count: Mapped[int] = mapped_column(Integer)
    image_assets: Mapped[list] = mapped_column(JSON, default=list)
    created_by: Mapped[int | None] = mapped_column(BigInteger)


class RevisionOperation(Identity, Base):
    __tablename__ = 'kh_document_revision_operation'
    __table_args__ = (Index('uq_revision_pending', 'document_id', unique=True, postgresql_where=text("state IN ('pending','conflict')")),)
    document_id: Mapped[int] = mapped_column(BigInteger)
    kind: Mapped[str] = mapped_column(String(20))
    state: Mapped[str] = mapped_column(String(20), default='pending')
    expected_version: Mapped[int] = mapped_column(Integer)
    expected_digest: Mapped[str] = mapped_column(String(64))
    payload: Mapped[dict] = mapped_column(JSON)
    created_by: Mapped[int | None] = mapped_column(BigInteger)


class Notification(Identity, Base):
    __tablename__ = 'kh_notification'
    __table_args__ = (Index('ix_notification_user_date', 'user_id', 'created_at'),)
    user_id: Mapped[int] = mapped_column(BigInteger)
    type: Mapped[str] = mapped_column(String(20))
    title: Mapped[str] = mapped_column(String(100))
    content: Mapped[str | None] = mapped_column(String(2000))
    document_id: Mapped[int | None] = mapped_column(BigInteger)
    sender_id: Mapped[int | None] = mapped_column(BigInteger)
    sender_name: Mapped[str | None] = mapped_column(String(50))
    is_read: Mapped[bool] = mapped_column(Boolean, server_default=text('false'))


MODELS = (Category, Comment, DocumentLike, DocumentFavorite, DocumentShare, DocumentVersion, RevisionOperation, Notification)
