"""V9只新增五表；第一次整体创建时种目录/默认授权，复查不重置授权。"""

import argparse
import asyncio
import re
from sqlalchemy import inspect, select, CheckConstraint, ForeignKeyConstraint, UniqueConstraint
from app.core.db import engine
from app.models.auth import Role
from app.models.rbac import Permission, RolePermission, UserPermission, Team, TeamMember
from app.core.permission_catalog import CATALOG, DEFAULT_ROLE_CODES
from app.scripts.migrate_v8 import validate_columns

MODELS = (Permission, RolePermission, UserPermission, Team, TeamMember)


def canonical(value):
    """只规整PG对IN/ANY和常量类型的等价重写，不接受任意不同检查。"""
    value = re.sub(r"\s+|[()]", "", value.lower())
    value = re.sub(r"::(?:charactervarying|smallint|integer|bigint|text)(?:\[\])?", "", value)
    return value.replace("=anyarray[", "in").replace("]", "")


def validate_table(connection, table):
    """核对列、PK、FK、唯一、检查和普通索引；不静默覆盖已有模式。"""
    validate_columns(connection, table)
    inspector = inspect(connection)
    if inspector.get_pk_constraint(table.name)["constrained_columns"] != [c.name for c in table.primary_key]:
        raise RuntimeError(table.name + " primary key differs")
    checks = {c["name"]: c["sqltext"] for c in inspector.get_check_constraints(table.name)}
    foreign = inspector.get_foreign_keys(table.name)
    uniques = inspector.get_unique_constraints(table.name)
    for constraint in table.constraints:
        if isinstance(constraint, CheckConstraint):
            if canonical(checks.get(constraint.name, "")) != canonical(str(constraint.sqltext)):
                raise RuntimeError(table.name + " check differs")
        elif isinstance(constraint, ForeignKeyConstraint):
            elements = list(constraint.elements)
            if not any(f["constrained_columns"] == [e.parent.name for e in elements]
                and f["referred_table"] == elements[0].column.table.name
                and f["referred_columns"] == [e.column.name for e in elements] for f in foreign):
                raise RuntimeError(table.name + " foreign key differs")
        elif isinstance(constraint, UniqueConstraint):
            if not any(u["column_names"] == [c.name for c in constraint.columns] for u in uniques):
                raise RuntimeError(table.name + " unique constraint missing")
    indexes = inspector.get_indexes(table.name)
    for expected in table.indexes:
        if not any(i["name"] == expected.name and i["unique"] == expected.unique
            and i["column_names"] == [c.name for c in expected.columns] for i in indexes):
            raise RuntimeError(table.name + " index differs")


async def seed_catalog(connection):
    """仅首次建表事务或空库初始化调用；不创建预设账号或团队。"""
    await connection.execute(Permission.__table__.insert(), [{"id": i, "parent_id": parent,
        "permission_name": name, "permission_code": code, "permission_type": kind,
        "menu_url": url, "icon": icon, "sort": sort, "status": 1}
        for i, parent, name, code, kind, url, icon, sort in CATALOG])
    roles = dict((await connection.execute(select(Role.code, Role.id).where(Role.code.in_(DEFAULT_ROLE_CODES)))).all())
    if roles.keys() != DEFAULT_ROLE_CODES.keys():
        raise RuntimeError("默认角色缺失；拒绝部分初始化")
    codes = {row[3]: row[0] for row in CATALOG}
    await connection.execute(RolePermission.__table__.insert(), [{"role_id": roles[role], "permission_id": codes[code]}
        for role, names in DEFAULT_ROLE_CODES.items() for code in names])


async def migrate():
    engine.echo = False
    try:
        async with engine.begin() as connection:
            names = set(await connection.run_sync(lambda c: inspect(c).get_table_names()))
            if not {"kh_user", "kh_role", "kh_user_role", "kh_auth_session", "kh_document", "kh_document_review"}.issubset(names):
                raise RuntimeError("需要完整V8数据库")
            new = {m.__tablename__ for m in MODELS}
            existing = names & new
            if existing and existing != new:
                raise RuntimeError("只存在部分V9表；拒绝猜测修复/重置授权")
            if not existing:
                for model in MODELS:
                    await connection.run_sync(lambda c, table=model.__table__: table.create(c))
                await seed_catalog(connection)
                print("V9 five tables and 17 permissions/8 role mappings created; old tables untouched")
            else:
                for model in MODELS:
                    await connection.run_sync(lambda c, table=model.__table__: validate_table(c, table))
                print("V9 schema verified; existing catalog/grants unchanged; no default grants restored")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
