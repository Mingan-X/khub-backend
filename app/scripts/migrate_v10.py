"""显式V10增量：版本登记表和三项默认授权，重跑不恢复主动撤销项。"""

import argparse
import asyncio
from sqlalchemy import inspect, select, text
from sqlalchemy.dialects.postgresql import insert
from app.core.db import engine
from app.core.security import ADMIN, USER, REVIEWER
from app.core.permission_catalog import CATALOG
from app.models.auth import Role
from app.models.rbac import Permission, RolePermission
from app.models.migration import SchemaMigration
from app.scripts.migrate_v9 import MODELS, validate_table

ADDED_GRANTS = ((USER, "document:edit"), (USER, "document:delete"), (REVIEWER, "search"))


async def apply_v10(connection):
    """调用方事务中原生PG锁协调首次登记；异常不留部分授权/完成记录。"""
    await connection.execute(text("SELECT pg_advisory_xact_lock(461010001)"))
    await connection.run_sync(lambda c: SchemaMigration.__table__.create(c, checkfirst=True))
    await connection.run_sync(lambda c: validate_table(c, SchemaMigration.__table__))
    if (await connection.execute(select(SchemaMigration.version).where(SchemaMigration.version == "v10"))).scalar_one_or_none():
        return False
    # 与管理授权共用ADMIN角色锁，避免首次补种与人为全量替换并发交错。
    admin = (await connection.execute(select(Role.id).where(Role.code == ADMIN).with_for_update())).scalar_one_or_none()
    if admin is None:
        raise RuntimeError("内置ADMIN角色缺失")
    roles = dict((await connection.execute(select(Role.code, Role.id).where(Role.code.in_((USER, REVIEWER))))).all())
    permissions = dict((await connection.execute(select(Permission.permission_code, Permission.id).where(
        Permission.permission_code.in_([code for _, code in ADDED_GRANTS]), Permission.deleted.is_(False)))).all())
    expected = {row[3]: row[0] for row in CATALOG}
    if len(roles) != 2 or any(permissions.get(code) != expected[code] for _, code in ADDED_GRANTS):
        raise RuntimeError("内置角色或权限目录不匹配；拒绝猜测补种")
    for role, code in ADDED_GRANTS:
        await connection.execute(insert(RolePermission).values(role_id=roles[role], permission_id=permissions[code])
                                 .on_conflict_do_nothing())
    await connection.execute(insert(SchemaMigration).values(version="v10"))
    return True


async def migrate():
    """显式迁移已有完整V9库，结构校验及一次性补种均由事务保护。"""
    engine.echo = False
    try:
        async with engine.begin() as connection:
            names = set(await connection.run_sync(lambda c: inspect(c).get_table_names()))
            if not {"kh_document", "kh_document_review", "kh_user", "kh_role", "kh_auth_session", "kh_user_role",
                    *(m.__tablename__ for m in MODELS)}.issubset(names):
                raise RuntimeError("需要完整V9数据库；请先完成之前的显式迁移")
            for model in MODELS:
                await connection.run_sync(lambda c, table=model.__table__: validate_table(c, table))
            applied = await apply_v10(connection)
            print("V10 migration applied: ledger and 3 default grants" if applied else
                  "V10 schema verified: defaults not restored; existing grants preserved")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
