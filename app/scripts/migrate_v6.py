"""只创建 V6 审核表；不重建旧表，不改变旧文档状态。"""

import argparse
import asyncio

from sqlalchemy import inspect

from app.core.db import engine
from app.models.document_review import DocumentReview


async def migrate() -> None:
    """核对元数据表存在，再在单个 PG DDL 事务里增量建审核表。"""
    engine.echo = False
    try:
        async with engine.begin() as connection:
            tables = await connection.run_sync(lambda c: inspect(c).get_table_names())
            if "kh_document" not in tables:
                raise RuntimeError("旧文档表不存在；本迁移不能初始化数据库")
            if "kh_document_review" in tables:
                actual = await connection.run_sync(lambda c: inspect(c).get_columns("kh_document_review"))
                expected = {column.name for column in DocumentReview.__table__.columns}
                if {column["name"] for column in actual} != expected:
                    raise RuntimeError("已有审核表结构不同；拒绝静默修改")
                by_name = {column["name"]: column for column in actual}
                for column in DocumentReview.__table__.columns:
                    found = by_name[column.name]
                    if found["nullable"] != column.nullable or not isinstance(found["type"], type(column.type)):
                        raise RuntimeError("已有审核表类型/可空性不同；拒绝静默修改")
                indexes = await connection.run_sync(lambda c: inspect(c).get_indexes("kh_document_review"))
                unique = next((i for i in indexes if i["name"] == "uq_review_one_pending"), None)
                if not unique or not unique["unique"] or unique["column_names"] != ["document_id"]:
                    raise RuntimeError("已有审核表缺少唯一待审约束")
                predicate = str(unique.get("dialect_options", {}).get("postgresql_where", "")).lower()
                if "review_result is null" not in predicate:
                    raise RuntimeError("唯一待审索引条件不同")
                checks = await connection.run_sync(lambda c: inspect(c).get_check_constraints("kh_document_review"))
                if not {"ck_review_result", "ck_review_before_status", "ck_review_source_version", "ck_review_decision_time"}.issubset({c["name"] for c in checks}):
                    raise RuntimeError("已有审核表缺少状态/版本检查约束")
                print("V6 review table already exists; no document rows changed")
                return
            await connection.run_sync(lambda c: DocumentReview.__table__.create(c))
            print("Created kh_document_review and constraints/indexes; no document rows changed")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true", help="允许只新增 V6 审核表/约束/索引")
    if parser.parse_args().run:
        asyncio.run(migrate())
    else:
        parser.print_help()
