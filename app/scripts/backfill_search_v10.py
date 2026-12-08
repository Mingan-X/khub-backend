"""显式按当前PG/Mongo发布源回填新全文索引；不改源文或调用模型。"""

import argparse
import asyncio
import json
from pathlib import Path
from sqlalchemy import select, func
from pymongo import AsyncMongoClient
from app.core.config import settings
from app.core.db import engine, SessionLocal
from app.core.elasticsearch import create_vector_index_service, create_search_index_service
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.repositories.document_content import DocumentContentRepository
from app.pipeline.orchestrator import PipelineOrchestrator
from app.pipeline.orchestrator import PipelineError
from app.mq.messages import SearchIndexMessage


async def backfill():
    """逐篇处理当前发布源；部分失败留报告，不修改源文或伪称全批成功。"""
    engine.echo = False
    if settings.elasticsearch_document_index == "kh_document":
        raise RuntimeError("不得对旧kh_document预览索引执行全文回填")
    completed = 0
    failures = []
    try:
        async with SessionLocal() as db:
            ceiling = (await db.scalar(select(func.max(Document.id)).where(
                Document.deleted.is_(False), Document.status == DocumentStatus.Published))) or 0
        async with AsyncMongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000) as mongo, \
            create_vector_index_service(settings) as vector, create_search_index_service(vector, settings) as search:
            repository = DocumentContentRepository(mongo[settings.mongo_db]["document_content"])
            pipeline = PipelineOrchestrator(SessionLocal, repository, None, None, vector, search)
            last = 0
            while last < ceiling:
                async with SessionLocal() as db:
                    ids = list((await db.scalars(select(Document.id).where(Document.id > last, Document.id <= ceiling,
                        Document.deleted.is_(False), Document.status == DocumentStatus.Published)
                        .order_by(Document.id).limit(100))).all())
                if not ids:
                    break
                for document_id in ids:
                    try:
                        await pipeline.handle_search_task(SearchIndexMessage(type="INDEX", document_id=str(document_id)))
                    except PipelineError as exc:
                        failures.append({"documentId": str(document_id), "error": type(exc).__name__})
                        print("V10 source failed:", document_id, type(exc).__name__, flush=True)
                    else:
                        completed += 1
                        print("V10 source processed:", document_id, flush=True)
                last = ids[-1]
        report = {"version": "v10", "index": settings.elasticsearch_document_index,
                  "status": "partial" if failures else "passed", "processed": completed,
                  "failures": failures, "source_data_modified": False, "model_requests": 0}
        path = Path(__file__).resolve().parents[2] / "tmp/maintenance/search-backfill.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print("V10 backfill:", report["status"], "processed", completed, "failed", len(failures))
        return report
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    if parser.parse_args().run:
        report = asyncio.run(backfill())
        raise SystemExit(2 if report["failures"] else 0)
    else:
        parser.print_help()
