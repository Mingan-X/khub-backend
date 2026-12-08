"""Add only the self-hosted memory scope table; cloud rows are untouched."""
import asyncio
from sqlalchemy import inspect, text
from app.core.db import engine
from app.models.memory import AiLocalMemoryScope
from app.scripts.migrate_v9 import validate_table
from app.scripts.migrate_v9 import canonical


async def apply(connection):
    await connection.execute(text('SELECT pg_advisory_xact_lock(461022001)'))
    tables = await connection.run_sync(lambda c: inspect(c).get_table_names())
    if 'kh_ai_memory_scope' not in tables:
        raise RuntimeError('Existing memory schema required')
    if AiLocalMemoryScope.__tablename__ not in tables:
        await connection.run_sync(AiLocalMemoryScope.__table__.create)
    await connection.run_sync(lambda c: validate_table(c, AiLocalMemoryScope.__table__))
    index = await connection.run_sync(lambda c: next(i for i in inspect(c).get_indexes(
        AiLocalMemoryScope.__tablename__) if i['name']=='uq_ai_local_memory_active'))
    if canonical(str(index.get('dialect_options',{}).get('postgresql_where',''))) != "state='active'":
        raise RuntimeError('Local scope index predicate differs')


async def main():
    engine.echo = False
    try:
        async with engine.begin() as connection:
            await apply(connection)
        print('Self-hosted memory schema ready; cloud scopes unchanged')
    finally:
        await engine.dispose()


if __name__ == '__main__':
    asyncio.run(main())
