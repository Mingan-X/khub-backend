"""V7 认证持久化模型：账号、角色、关联与一次登录的有效状态。"""

from datetime import datetime
from sqlalchemy import BigInteger, Boolean, CheckConstraint, DateTime, ForeignKey, Index, SmallInteger, String, func, text
from sqlalchemy.orm import Mapped, mapped_column
from app.core.base import Base


class User(Base):
    """密码只保存成熟库生成的哈希；软删除后允许重新使用用户名。"""
    __tablename__ = "kh_user"
    __table_args__ = (
        Index("uq_user_active_username", "username", unique=True, postgresql_where=text("deleted = false")),
        CheckConstraint("status IN (0, 1)", name="ck_user_status"),
        Index("uq_user_active_email", func.lower(text("email")), unique=True,
              postgresql_where=text("deleted = false AND email IS NOT NULL")),
        CheckConstraint("email_verified IN (0, 1)", name="ck_user_email_verified"),
        CheckConstraint("credentials_version >= 1", name="ck_user_credentials_version"),
        CheckConstraint("email_version >= 0", name="ck_user_email_version"),
    )
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    username: Mapped[str] = mapped_column(String(50), nullable=False)
    password_hash: Mapped[str] = mapped_column(String(512), nullable=False)
    real_name: Mapped[str | None] = mapped_column(String(100))
    email: Mapped[str | None] = mapped_column(String(255))
    pending_email: Mapped[str | None] = mapped_column(String(255))
    """待确认的新邮箱；成功验证前不覆盖现有邮箱。"""
    email_verified: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default=text("1"))
    """登录邮箱要求是否已满足，与管理员禁用状态独立。"""
    credentials_version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("1"))
    """密码改变时递增，使此前发出的找回凭据失效。"""
    email_version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    """邮箱流程世代，阻止过时令牌或迟到邮件覆盖新请求。"""
    last_login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    avatar: Mapped[str | None] = mapped_column(String(500))
    status: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default=text("1"))
    deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class Role(Base):
    """角色状态参与每次鉴权；停用角色立即影响后续请求。"""
    __tablename__ = "kh_role"
    __table_args__ = (CheckConstraint("status IN (0, 1)", name="ck_role_status"),)
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    code: Mapped[str] = mapped_column(String(50), unique=True, nullable=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    description: Mapped[str | None] = mapped_column(String(200))
    status: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default=text("1"))


class UserRole(Base):
    """复合主键同时阻止重复授予；外键不级联删除审计所需账号。"""
    __tablename__ = "kh_user_role"
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_user.id"), primary_key=True)
    role_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_role.id"), primary_key=True)


class AuthSession(Base):
    """一行对应一次登录；只存 refresh 编号，不存明文 token。"""
    __tablename__ = "kh_auth_session"
    __table_args__ = (
        CheckConstraint("expires_at > created_at", name="ck_auth_session_expiry"),
        Index("ix_auth_session_user", "user_id"),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_user.id"), nullable=False)
    refresh_jti: Mapped[str] = mapped_column(String(36), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
