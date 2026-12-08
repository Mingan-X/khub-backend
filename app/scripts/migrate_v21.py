"""V21八表增量；显式执行，结构/种子冲突拒绝，既有授权和正文不改。"""
import argparse
import asyncio
from sqlalchemy import inspect, select, text
from app.core.db import engine
from app.models.collaboration import MODELS, Category
from app.models.rbac import Permission
from app.models.migration import SchemaMigration
from app.scripts.migrate_v9 import validate_table, canonical

PERMISSIONS = ((4000000000000000016,'分类管理','document:category'),(4000000000000000019,'分类查询','document:category:query'),(4000000000000000017,'文档版本','document:version'))
CATEGORIES = ((7000000000000000001,'制度规范'),(7000000000000000002,'技术文档'),(7000000000000000003,'操作手册'))


def verify_schema(conn):
    for model in MODELS: validate_table(conn,model.__table__)
    row=next(i for i in inspect(conn).get_indexes('kh_document_revision_operation') if i['name']=='uq_revision_pending')
    if canonical(str(row.get('dialect_options',{}).get('postgresql_where',''))) != canonical("state IN ('pending','conflict')"):
        raise RuntimeError('pending index differs')


async def apply_v21(conn, *, fresh=False):
    await conn.execute(text('SELECT pg_advisory_xact_lock(461021001)'))
    versions=set((await conn.execute(select(SchemaMigration.version))).scalars())
    if 'v16' not in versions: raise RuntimeError('需要先完成V16结构')
    if 'v21' in versions:
        await conn.run_sync(verify_schema); return False
    tables=set(await conn.run_sync(lambda c:inspect(c).get_table_names()))
    if not fresh and tables & {m.__tablename__ for m in MODELS}: raise RuntimeError('未登记的V21表，拒绝猜测修复')
    for model in MODELS:
        if model.__tablename__ not in tables: await conn.run_sync(model.__table__.create)
    for ident,name,code in PERMISSIONS:
        existing=(await conn.execute(select(Permission.id,Permission.permission_code).where((Permission.id==ident)|(Permission.permission_code==code)))).all()
        if existing and existing!=[(ident,code)]: raise RuntimeError('V21权限种子ID/码冲突')
        if not existing: await conn.execute(Permission.__table__.insert().values(id=ident,parent_id=4000000000000000002,permission_name=name,permission_code=code,permission_type=2,sort=ident%10,status=1))
    for index,(ident,name) in enumerate(CATEGORIES):
        rows=(await conn.execute(select(Category.id,Category.name).where((Category.id==ident)|(Category.name==name)))).all()
        if rows and rows!=[(ident,name)]: raise RuntimeError('V21默认分类冲突')
        if not rows: await conn.execute(Category.__table__.insert().values(id=ident,name=name,parent_id=0,sort=index+1))
    await conn.run_sync(verify_schema)
    await conn.execute(SchemaMigration.__table__.insert().values(version='v21'))
    return True


async def main():
    engine.echo=False
    try:
        async with engine.begin() as conn: changed=await apply_v21(conn)
        print('V21 applied' if changed else 'V21 verified; data unchanged')
    finally: await engine.dispose()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--run',action='store_true')
    if p.parse_args().run: asyncio.run(main())
    else:p.print_help()
