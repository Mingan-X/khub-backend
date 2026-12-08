"""精确操作恢复工具：默认只读元数据；--run --operation ID才重核CAS并完成。

不得删除pending记录或将冲突状态强行标完成。CLI由有数据库权限的维护者使用，
不暴露公开恢复HTTP。已发布稿恢复后派生索引需走既有显式重建路径。
"""
import argparse,asyncio,json
from sqlalchemy import select
from pymongo import AsyncMongoClient
from app.core.db import engine,SessionLocal
from app.core.config import settings
from app.models.collaboration import RevisionOperation
from app.repositories.document_content import DocumentContentRepository
from app.services.document_revision import complete


async def main(operation,run):
    engine.echo=False
    try:
        if run and operation is None:raise RuntimeError('执行恢复必须指定单个operation')
        if run:
            async with AsyncMongoClient(settings.mongo_uri) as mongo,SessionLocal() as db:
                doc=await complete(db,DocumentContentRepository(mongo[settings.mongo_db]['document_content']),operation)
                print(json.dumps({'operation':str(operation),'documentId':str(doc.id),'completed':True,'reindex_required':doc.status==1}))
        else:
            async with SessionLocal() as db:
                q=select(RevisionOperation).order_by(RevisionOperation.created_at).limit(100)
                q=q.where(RevisionOperation.id==operation) if operation else q.where(RevisionOperation.state.in_(['pending','conflict']))
                print(json.dumps([{'id':str(r.id),'documentId':str(r.document_id),'kind':r.kind,'state':r.state,'expectedVersion':r.expected_version} for r in (await db.scalars(q)).all()]))
    finally:await engine.dispose()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--operation',type=int);p.add_argument('--run',action='store_true')
    args=p.parse_args();asyncio.run(main(args.operation,args.run))
