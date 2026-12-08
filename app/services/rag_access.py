"""在段落进入第三方模型前核对当前PG来源和Mongo正文；不改原数据。"""

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime
from fastapi import HTTPException
from app.pipeline.types import PipelineDocument
from app.schemas.ai import ChunkHit
from app.services.query_scope import QuerySource, actor_fingerprint

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SourceEvidence:
    """只保留源元数据和正文指纹，不长时间保留整篇正文或PG会话。"""
    source: QuerySource
    version: int
    digest: str


@dataclass(frozen=True)
class VerifiedHit:
    """可送排序模型的段落及其核验依据，后续等待后再次检查该依据。"""
    hit: ChunkHit
    evidence: SourceEvidence


def body_fingerprint(body, document_id):
    """损坏/缺失源不能提供证据；数据库连接故障由调用方传播503。"""
    if (body is None or body.get("documentId") != document_id or body.get("deleted")
            or not isinstance(body.get("content"), str) or not body["content"].strip()
            or not isinstance(body.get("version"), int) or isinstance(body["version"], bool) or body["version"] < 1):
        return None
    return int(body["version"]), hashlib.sha256(body["content"].encode()).hexdigest()


class RagAccessService:
    """有限候选逐源重建比对，不调用Embedding重建、不持锁等待模型。"""

    def __init__(self, scope, repository, chunking):
        self.scope, self.repository, self.chunking = scope, repository, chunking

    async def verify(self, channels, sources):
        """两路共用一次源读取，原始命中要与重建块全部非向量字段一致。"""
        known = {source.id: source for source in sources}
        requested = {}
        for channel in channels:
            for row in channel:
                requested.setdefault(row.chunk.document_id, set()).add(row.chunk.chunk_id)
        expected = {};evidence = {}
        for document_id, chunk_ids in requested.items():
            source = known.get(document_id)
            if source is None:
                continue
            body = await self.repository.get_by_content_id(source.content_id)
            fingerprint = body_fingerprint(body, document_id)
            if fingerprint is None:
                logger.warning("RAG source excluded: document_id=%s reason=missing_or_invalid_body", document_id)
                continue
            fields = source.fields
            document = PipelineDocument(id=document_id, title=fields["title"], summary=fields["summary"],
                content=body["content"], status=fields["status"], is_public=fields["isPublic"],
                category_id=fields["categoryId"], author_id=fields["authorId"], team_id=fields["teamId"],
                publish_time=datetime.fromisoformat(fields["publishTime"]) if fields["publishTime"] else None)
            expected.update({chunk.chunk_id: chunk for chunk in self.chunking.chunk(document) if chunk.chunk_id in chunk_ids})
            evidence[document_id] = SourceEvidence(source, *fingerprint)
        valid = [];stale = 0
        for channel in channels:
            verified = []
            for row in channel:
                current = expected.get(row.chunk.chunk_id)
                if (current is None or row.chunk.model_dump(exclude={"embedding"}) != current.model_dump(exclude={"embedding"})):
                    stale += 1
                    continue
                chunk = row.chunk
                hit = ChunkHit(chunk_id=chunk.chunk_id, document_id=chunk.document_id,
                    document_title=chunk.document_title, content=chunk.content, heading=chunk.heading, score=row.score)
                verified.append(VerifiedHit(hit, evidence[chunk.document_id]))
            valid.append(verified)
        return valid, stale

    async def revalidate(self, actor, reauthenticate, hits):
        """每个外部模型调用前和最终返回前检查；变更丢弃结果，返回409。"""
        current_actor = await reauthenticate()
        if actor_fingerprint(current_actor) != actor_fingerprint(actor):
            raise HTTPException(409, "检索期间授权发生变化，请重新查询")
        sources = {source.id: source for source in await self.scope.read(current_actor)}
        by_document = {row.hit.document_id: row.evidence for row in hits}
        for document_id, evidence in by_document.items():
            if sources.get(document_id) != evidence.source:
                raise HTTPException(409, "检索资料的发布状态发生变化，请重新查询")
            body = await self.repository.get_by_content_id(evidence.source.content_id)
            if body_fingerprint(body, document_id) != (evidence.version, evidence.digest):
                raise HTTPException(409, "检索资料的正文发生变化，请重新查询")
        return current_actor
