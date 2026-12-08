"""V8显式增量迁移：只补账号/角色列和约束，拒绝静默修正旧邮箱。"""

import argparse
import asyncio
import re
from sqlalchemy import inspect, text
from app.core.db import engine
from app.models.auth import User, Role

USER_COLUMNS = {
    "email_verified": "SMALLINT NOT NULL DEFAULT 1",
    "last_login_at": "TIMESTAMP WITH TIME ZONE NULL",
    "credentials_version": "BIGINT NOT NULL DEFAULT 1",
    "pending_email": "VARCHAR(255) NULL",
    "email_version": "BIGINT NOT NULL DEFAULT 0",
}
CHECKS = {"ck_user_email_verified": "email_verified IN (0,1)",
          "ck_user_credentials_version": "credentials_version >= 1", "ck_user_email_version": "email_version >= 0"}


def normalized(value):
    return re.sub(r"\s+|[()]|::(?:smallint|integer|bigint|text)", "", value.lower())


def validate_columns(connection, table):
    actual = {c["name"]: c for c in inspect(connection).get_columns(table.name)}
    if actual.keys() != {c.name for c in table.columns}:
        raise RuntimeError(table.name + "字段不匹配，拒绝静默修改")
    for column in table.columns:
        found = actual[column.name]
        if (not isinstance(found["type"], type(column.type)) or found["nullable"] != column.nullable
                or getattr(found["type"], "length", None) != getattr(column.type, "length", None)
                or getattr(found["type"], "timezone", None) != getattr(column.type, "timezone", None)):
            raise RuntimeError(table.name + "." + column.name + "类型/可空性不匹配")


async def migrate():
    engine.echo = False
    try:
        async with engine.begin() as connection:
            tables = await connection.run_sync(lambda c: inspect(c).get_table_names())
            if not {"kh_user", "kh_role", "kh_user_role", "kh_auth_session", "kh_document", "kh_document_review"}.issubset(tables):
                raise RuntimeError("需要完整V7数据库，不能用本命令初始化")
            duplicates = await connection.execute(text("SELECT count(*) FROM (SELECT lower(email) FROM kh_user WHERE deleted=false AND email IS NOT NULL GROUP BY lower(email) HAVING count(*)>1) AS duplicates"))
            if duplicates.scalar_one():
                raise RuntimeError("存在重复邮箱，请先人工确认，不批量改写")
            columns = await connection.run_sync(lambda c: {v["name"] for v in inspect(c).get_columns("kh_user")})
            for name, ddl in USER_COLUMNS.items():
                if name not in columns:
                    # 名称和DDL均为固定常量，不来自请求或用户输入。
                    await connection.execute(text(f"ALTER TABLE kh_user ADD COLUMN {name} {ddl}"))
            role_columns = await connection.run_sync(lambda c: {v["name"] for v in inspect(c).get_columns("kh_role")})
            if "description" not in role_columns:
                await connection.execute(text("ALTER TABLE kh_role ADD COLUMN description VARCHAR(200) NULL"))
            checks = await connection.run_sync(lambda c: {v["name"]:v["sqltext"] for v in inspect(c).get_check_constraints("kh_user")})
            for name, expression in CHECKS.items():
                if name not in checks:
                    await connection.execute(text(f"ALTER TABLE kh_user ADD CONSTRAINT {name} CHECK ({expression})"))
                else:
                    wanted = normalized(expression)
                    allowed = {wanted, "email_verified=anyarray[0,1]"} if name == "ck_user_email_verified" else {wanted}
                    if normalized(checks[name]) not in allowed:
                        raise RuntimeError("已有检查约束不同，拒绝静默修改")
            indexes = await connection.run_sync(lambda c: inspect(c).get_indexes("kh_user"))
            index = next((i for i in indexes if i["name"] == "uq_user_active_email"), None)
            if index is None:
                await connection.execute(text("CREATE UNIQUE INDEX uq_user_active_email ON kh_user (lower(email)) WHERE deleted=false AND email IS NOT NULL"))
            else:
                expression = normalized(str(index.get("expressions", [""])[0]))
                predicate = normalized(str(index.get("dialect_options", {}).get("postgresql_where", "")))
                if (not index["unique"] or expression != "loweremail" or predicate != "deleted=falseandemailisnotnull"):
                    raise RuntimeError("邮箱唯一索引定义不同，拒绝静默修改")
            await connection.run_sync(lambda c: validate_columns(c, User.__table__))
            await connection.run_sync(lambda c: validate_columns(c, Role.__table__))
        print("V8 columns/checks/email index verified; original account/document states and hashes retained")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
