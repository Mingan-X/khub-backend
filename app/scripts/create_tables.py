import asyncio
from sqlalchemy import inspect
from sqlalchemy.dialects.postgresql import insert

from app.core.base import Base
from app.core.db import engine
from app.models.document import Document  # noqa: F401
from app.models.document_review import DocumentReview  # noqa: F401
from app.models.auth import User, Role, UserRole, AuthSession  # noqa: F401
from app.scripts.migrate_v7 import ROLES
from app.models.rbac import Permission, RolePermission, UserPermission, Team, TeamMember  # noqa: F401
from app.scripts.migrate_v9 import seed_catalog
from app.models.migration import SchemaMigration  # noqa: F401
from app.scripts.migrate_v10 import apply_v10
from app.models.chat import AiSession, AiMessage  # noqa: F401
from app.scripts.migrate_v13 import apply_v13
from app.models.memory import AiMemoryScope  # noqa: F401
from app.scripts.migrate_v16 import apply_v16
from app.scripts.migrate_v21 import apply_v21


async def initialize_empty(conn) -> None:
    """同一事务中初始化空库；检查已有表在任何DDL/补种之前执行。"""
    tables = await conn.run_sync(lambda c: inspect(c).get_table_names())
    if tables:
        raise RuntimeError("数据库已有表，请使用对应版本的显式增量迁移")
    await conn.run_sync(Base.metadata.create_all)
    for role_id, code, name in ROLES:
        await conn.execute(insert(Role).values(id=role_id, code=code, name=name, status=1)
                           .on_conflict_do_nothing(index_elements=[Role.code]))
    await seed_catalog(conn)
    await apply_v10(conn)
    await apply_v13(conn, fresh=True)
    await apply_v16(conn, fresh=True)
    await apply_v21(conn, fresh=True)


async def main() -> None:
    """仅初始化空库十五表；已有库须显式迁移。"""
    engine.echo = False
    try:
        async with engine.begin() as conn:
            await initialize_empty(conn)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
