"""显式创建会话/消息两表并登记，旧表/授权不改，部分模式拒绝猜测修复。"""

import argparse
import asyncio
from sqlalchemy import inspect, select, text, MetaData
from app.core.db import engine
from app.models.auth import User  # noqa: F401，解析外键
from app.models.chat import AiSession, AiMessage
from app.models.migration import SchemaMigration
from app.scripts.migrate_v9 import validate_table

MODELS = (AiSession, AiMessage)


def historical_message_table():
    """保留V13原模式，不让后续ORM新增列改变旧版本迁移的定义。"""
    metadata = MetaData()
    User.__table__.to_metadata(metadata)
    AiSession.__table__.to_metadata(metadata)
    table = AiMessage.__table__.to_metadata(metadata)
    table._columns.remove(table.c.context_evidence)
    return table


def verify_schema(connection):
    """除了通用列/PK/检查/索引，还核对JSONB、时区和级联外键选项。"""
    inspector = inspect(connection)
    has_evidence = "context_evidence" in {c["name"] for c in inspector.get_columns(AiMessage.__tablename__)}
    for model in MODELS:
        expected_table = historical_message_table() if model is AiMessage and not has_evidence else model.__table__
        validate_table(connection, expected_table)
        foreign = inspector.get_foreign_keys(model.__tablename__)
        for expected in model.__table__.foreign_key_constraints:
            field = next(iter(expected.elements)).parent.name
            match = next(row for row in foreign if row["constrained_columns"] == [field])
            if (match.get("options", {}).get("ondelete") or "NO ACTION") != (expected.ondelete or "NO ACTION"):
                raise RuntimeError("V13 foreign key delete behavior differs")


async def apply_v13(connection, *, fresh=False):
    """调用方持单个PG事务；fresh仅由当前空库初始化路径调用。"""
    await connection.execute(text("SELECT pg_advisory_xact_lock(461013001)"))
    names = set(await connection.run_sync(lambda c: inspect(c).get_table_names()))
    required = {"kh_user", "kh_role", "kh_user_role", "kh_auth_session", "kh_permission", "kh_role_permission",
                "kh_user_permission", "kh_team", "kh_team_member", "kh_document", "kh_document_review", "kh_schema_migration"}
    if not required.issubset(names):
        raise RuntimeError("需要完整V12数据库")
    await connection.run_sync(lambda c: validate_table(c, SchemaMigration.__table__))
    applied = (await connection.execute(select(SchemaMigration.version).where(SchemaMigration.version == "v13"))).scalar_one_or_none()
    existing = names & {model.__tablename__ for model in MODELS}
    if applied:
        if len(existing) != 2:
            raise RuntimeError("V13登记与表结构不一致")
        await connection.run_sync(verify_schema)
        return False
    if existing and (not fresh or len(existing) != 2):
        raise RuntimeError("存在未登记的V13表，拒绝覆盖或推测迁移")
    if not existing:
        for model in MODELS:
            table = historical_message_table() if model is AiMessage else model.__table__
            await connection.run_sync(lambda c, table=table: table.create(c))
    await connection.run_sync(verify_schema)
    await connection.execute(SchemaMigration.__table__.insert().values(version="v13"))
    return True


async def migrate():
    engine.echo = False
    try:
        async with engine.begin() as connection:
            applied = await apply_v13(connection)
        print("V13 two chat tables created and registered" if applied else "V13 schema verified; existing history unchanged")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
