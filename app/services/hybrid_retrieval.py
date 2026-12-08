"""BM25/kNN有效候选按RRF融合，再做已授权精排；不生成回答。"""

import asyncio
import logging
import math
from dataclasses import dataclass, replace
from fastapi import HTTPException
from app.services.rag_access import VerifiedHit

logger = logging.getLogger(__name__)


def rrf_fuse(keyword_hits: list[VerifiedHit], vector_hits: list[VerifiedHit], constant: float) -> list[VerifiedHit]:
    """标准业务排名融合：每个通道同一块只算一次，并列按块ID稳定排序。"""
    if not math.isfinite(constant) or constant <= 0:
        raise ValueError("RRF常数必须为正")
    fused = {}
    for channel, rows in (("bm25_score", keyword_hits), ("vector_score", vector_hits)):
        unique = {};rank = 0
        for row in sorted(rows, key=lambda item: (-item.hit.score, item.hit.chunk_id)):
            if row.hit.chunk_id in unique:
                continue
            unique[row.hit.chunk_id] = True;rank += 1
            contribution = 1 / (constant + rank)
            existing = fused.get(row.hit.chunk_id)
            if existing is None:
                hit = row.hit.model_copy(update={"score": contribution, channel: row.hit.score})
                fused[row.hit.chunk_id] = replace(row, hit=hit)
            else:
                if existing.evidence != row.evidence or existing.hit.content != row.hit.content:
                    raise HTTPException(409, "两路检索的同一块来源不一致")
                hit = existing.hit.model_copy(update={"score": existing.hit.score + contribution, channel: row.hit.score})
                fused[row.hit.chunk_id] = replace(existing, hit=hit)
    return sorted(fused.values(), key=lambda row: (-row.hit.score, row.hit.chunk_id))


@dataclass(frozen=True)
class RetrievalResult:
    """结果及本次实际模式；HTTP用响应头说明降级，保持数组响应契约。"""
    hits: list[VerifiedHit]
    mode: str
    rerank: str
    stale: int


class HybridRetrievalService:
    """问题向量化→两路召回→当前块验证→RRF→权限复核→精排→复核。"""

    def __init__(self, scope, embedding, search, access, reranker, config):
        self.scope, self.embedding, self.search = scope, embedding, search
        self.access, self.reranker, self.config = access, reranker, config

    async def retrieve(self, query, top_k, actor, reauthenticate):
        """向量模型失败降为关键词；ES或当前源读取故障仍503。"""
        stage = "scope"
        try:
            async with asyncio.timeout(self.config.rag_retrieval_timeout_seconds):
                sources = await self.scope.read(actor)
                vector = None
                if sources:
                    try:
                        async with asyncio.timeout(self.config.rag_query_embedding_timeout_seconds):
                            vector = await self.embedding.embed(query)
                    except Exception as exc:
                        logger.warning("RAG query embedding fallback: error=%s", type(exc).__name__)
                stage = "search"
                channels = await self.search.search(query, vector, sources)
                stage = "verify_body"
                verified, stale = await self.access.verify(channels, sources)
                stage = "fuse"
                fused = rrf_fuse(*verified, self.config.rag_rrf_c)
                # 精排是外部模型：候选必须在发送前再次通过当前权限/正文核验。
                stage = "before_rerank_revalidation"
                await self.access.revalidate(actor, reauthenticate, fused)
                stage = "rerank"
                result, state = await self.reranker.rerank(query, fused, len(fused))
                if state == "applied" and self.config.rag_min_score > 0:
                    result = [row for row in result if row.hit.score >= self.config.rag_min_score]
                result = result[:top_k]
                stage = "final_revalidation"
                await self.access.revalidate(actor, reauthenticate, result)
                return RetrievalResult(result, "hybrid" if vector is not None else "keyword", state, stale)
        except HTTPException:
            raise
        except Exception as exc:
            logger.error("RAG retrieval failed: stage=%s error=%s", stage, type(exc).__name__)
            raise HTTPException(503, "知识库检索或来源验证暂时不可用") from None
