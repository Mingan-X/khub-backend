"""V16显式增量：一列来源证据、一表云范围；事务内登记，可重复核验。"""

import argparse
import asyncio
from sqlalchemy import inspect, select, text
from app.core.db import engine
from app.models.memory import AiMemoryScope
from app.models.chat import AiMessage
from app.models.migration import SchemaMigration
from app.scripts.migrate_v13 import verify_schema as verify_chat
from app.scripts.migrate_v9 import validate_table, canonical


def verify_schema(connection):
    verify_chat(connection)
    validate_table(connection, AiMessage.__table__)
    validate_table(connection, AiMemoryScope.__table__)
    index = next(i for i in inspect(connection).get_indexes(AiMemoryScope.__tablename__) if i["name"] == "uq_ai_memory_active")
    if canonical(str(index.get("dialect_options", {}).get("postgresql_where", ""))) != "state='active'":
        raise RuntimeError("V16 active scope index predicate differs")


async def apply_v16(connection, *, fresh=False):
    await connection.execute(text("SELECT pg_advisory_xact_lock(461016001)"))
    versions = set((await connection.execute(select(SchemaMigration.version))).scalars())
    if "v13" not in versions:
        raise RuntimeError("需要先完成V13迁移")
    if "v16" in versions:
        await connection.run_sync(verify_schema)
        return False
    await connection.run_sync(verify_chat)
    tables = set(await connection.run_sync(lambda c: inspect(c).get_table_names()))
    columns = await connection.run_sync(lambda c: {r["name"] for r in inspect(c).get_columns("kh_ai_message")})
    if not fresh and ("kh_ai_memory_scope" in tables or "context_evidence" in columns):
        raise RuntimeError("存在未登记V16结构，拒绝猜测修复")
    if "context_evidence" not in columns:
        await connection.execute(text("ALTER TABLE kh_ai_message ADD COLUMN context_evidence JSONB NULL"))
    if "kh_ai_memory_scope" not in tables:
        await connection.run_sync(AiMemoryScope.__table__.create)
    await connection.run_sync(verify_schema)
    await connection.execute(SchemaMigration.__table__.insert().values(version="v16"))
    return True


async def migrate():
    engine.echo = False
    try:
        async with engine.begin() as connection:
            changed = await apply_v16(connection)
        print("V16 applied" if changed else "V16 schema verified; data unchanged")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
