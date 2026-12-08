"""显式增量创建四张认证表和三种角色；不改旧文档/审核/正文/索引。"""

import argparse
import asyncio
from sqlalchemy import inspect, select
from sqlalchemy.dialects.postgresql import insert
from app.core.db import engine
from app.models.auth import AuthSession, Role, User, UserRole

ROLES = ((2000000000000000001, "ROLE_ADMIN", "管理员"),
         (2000000000000000002, "ROLE_REVIEWER", "审核员"),
         (2000000000000000003, "ROLE_USER", "普通用户"))


def validate_table(connection, table):
    """已有表必须与已确认模型相符；拒绝静默修复不兼容结构。"""
    inspector = inspect(connection)
    actual = {c["name"]: c for c in inspector.get_columns(table.name)}
    if actual.keys() != {c.name for c in table.columns}:
        raise RuntimeError(f"{table.name} columns differ")
    for column in table.columns:
        found = actual[column.name]
        if (found["nullable"] != column.nullable or not isinstance(found["type"], type(column.type))
                or getattr(found["type"], "length", None) != getattr(column.type, "length", None)
                or getattr(found["type"], "timezone", None) != getattr(column.type, "timezone", None)):
            raise RuntimeError(f"{table.name}.{column.name} type differs")
    if inspector.get_pk_constraint(table.name)["constrained_columns"] != [c.name for c in table.primary_key]:
        raise RuntimeError(f"{table.name} primary key differs")
    constraints = inspector.get_check_constraints(table.name)
    for constraint in table.constraints:
        from sqlalchemy import CheckConstraint, ForeignKeyConstraint, UniqueConstraint
        if isinstance(constraint, CheckConstraint):
            actual_check = next((c for c in constraints if c["name"] == constraint.name), None)
            if actual_check is None:
                raise RuntimeError(f"{table.name} check missing")
            # PG 会把 IN 改写成 ANY(ARRAY)；只接受本模型对应的窄范围表达式。
            import re
            actual_expression = re.sub(r"\s+|[()]|::(?:smallint|integer|bigint)", "", actual_check["sqltext"].lower())
            if constraint.name in {"ck_user_status", "ck_role_status"}:
                if actual_expression not in {"statusin0,1", "status=anyarray[0,1]"}:
                    raise RuntimeError(f"{table.name} status check differs")
            elif constraint.name == "ck_auth_session_expiry" and actual_expression != "expires_at>created_at":
                raise RuntimeError("session expiry check differs")
        if isinstance(constraint, ForeignKeyConstraint):
            first = next(iter(constraint.elements))
            if not any(c["constrained_columns"] == [e.parent.name for e in constraint.elements]
                       and c["referred_table"] == first.column.table.name
                       and c["referred_columns"] == [e.column.name for e in constraint.elements]
                       for c in inspector.get_foreign_keys(table.name)):
                raise RuntimeError(f"{table.name} foreign key differs")
        if isinstance(constraint, UniqueConstraint):
            if not any(c["column_names"] == [col.name for col in constraint.columns]
                       for c in inspector.get_unique_constraints(table.name)):
                raise RuntimeError(f"{table.name} unique constraint missing")
    indexes = inspector.get_indexes(table.name)
    for expected in table.indexes:
        actual_index = next((i for i in indexes if i["name"] == expected.name), None)
        if (actual_index is None or actual_index["unique"] != expected.unique
                or actual_index["column_names"] != [c.name for c in expected.columns]):
            raise RuntimeError(f"{table.name} index differs")
        if expected.name == "uq_user_active_username":
            predicate = str(actual_index.get("dialect_options", {}).get("postgresql_where", "")).lower()
            if "deleted = false" not in predicate:
                raise RuntimeError("username unique predicate differs")


async def migrate():
    engine.echo = False
    try:
        async with engine.begin() as connection:
            tables = await connection.run_sync(lambda c: inspect(c).get_table_names())
            if not {"kh_document", "kh_document_review"}.issubset(tables):
                raise RuntimeError("需要已有完整 V6 数据库")
            for model in (User, Role, UserRole, AuthSession):
                if model.__tablename__ in tables:
                    await connection.run_sync(lambda c, table=model.__table__: validate_table(c, table))
                else:
                    await connection.run_sync(lambda c, table=model.__table__: table.create(c))
            for role_id, code, name in ROLES:
                # 相同code的既有角色不能被迁移重新启用或覆盖。
                await connection.execute(insert(Role).values(id=role_id, code=code, name=name, status=1)
                                         .on_conflict_do_nothing(index_elements=[Role.code]))
        print("V7 authentication tables verified; seeded roles only; old business rows untouched")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
