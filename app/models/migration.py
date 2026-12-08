"""最小应用版本登记，仅记录一次性数据步骤，不提供通用迁移引擎。"""

from datetime import datetime
from sqlalchemy import String, DateTime, func
from sqlalchemy.orm import Mapped, mapped_column
from app.core.base import Base


class SchemaMigration(Base):
    __tablename__ = "kh_schema_migration"
    version: Mapped[str] = mapped_column(String(50), primary_key=True)
    """已成功应用的数据步骤版本，例如v10；记录与业务补种同事务提交。"""
    applied_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    """应用成功的服务器时间；重跑不会重置。"""
