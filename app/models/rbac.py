"""V9权限/团队关系；父树根为0，写操作在管理事务中验证祖先关系。"""

from datetime import datetime
from sqlalchemy import BigInteger, Boolean, CheckConstraint, DateTime, ForeignKey, Index, Integer, SmallInteger, String, func, text
from sqlalchemy.orm import Mapped, mapped_column
from app.core.base import Base


class Permission(Base):
    """code承担授权身份且全局唯一；parent只组织展示，不自动继承权限。"""
    __tablename__ = "kh_permission"
    __table_args__ = (CheckConstraint("permission_type IN (1,2,3)", name="ck_permission_type"),
                      CheckConstraint("status IN (0,1)", name="ck_permission_status"),
                      CheckConstraint("parent_id >= 0", name="ck_permission_parent"),
                      Index("ix_permission_parent", "parent_id"))
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    parent_id: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    permission_name: Mapped[str] = mapped_column(String(50), nullable=False)
    permission_code: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    permission_type: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    menu_url: Mapped[str | None] = mapped_column(String(200))
    api_url: Mapped[str | None] = mapped_column(String(500))
    method: Mapped[str | None] = mapped_column(String(10))
    icon: Mapped[str | None] = mapped_column(String(50))
    sort: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    status: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())
    deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))


class RolePermission(Base):
    """自然复合主键约束每个角色/权限只关联一次。"""
    __tablename__ = "kh_role_permission"
    __table_args__ = (Index("ix_role_permission_permission", "permission_id"),)
    role_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_role.id"), primary_key=True)
    permission_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_permission.id"), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class UserPermission(Base):
    """直接授权是相加，不引入deny或覆盖角色授权。"""
    __tablename__ = "kh_user_permission"
    __table_args__ = (Index("ix_user_permission_permission", "permission_id"),)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_user.id"), primary_key=True)
    permission_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_permission.id"), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class Team(Base):
    """负责人和成员关系独立；V15仅启用未删团队作为已发布文档读取来源。"""
    __tablename__ = "kh_team"
    __table_args__ = (CheckConstraint("status IN (0,1)", name="ck_team_status"),
                      CheckConstraint("parent_id >= 0", name="ck_team_parent"), Index("ix_team_parent", "parent_id"))
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    team_name: Mapped[str] = mapped_column(String(100), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(50))
    description: Mapped[str | None] = mapped_column(String(500))
    leader_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("kh_user.id"))
    parent_id: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    sort: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    status: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())
    deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))


class TeamMember(Base):
    """成员唯一关联；leader标记不等于系统管理员角色。"""
    __tablename__ = "kh_team_member"
    __table_args__ = (CheckConstraint("member_role IN ('member','leader')", name="ck_team_member_role"),
                      Index("ix_team_member_user", "user_id"))
    team_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_team.id"), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("kh_user.id"), primary_key=True)
    member_role: Mapped[str] = mapped_column(String(20), nullable=False, server_default=text("'member'"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
