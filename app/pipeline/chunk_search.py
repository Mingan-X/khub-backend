"""官方ES异步查询，保持原块索引mapping，两个通道均做ID范围预过滤。"""

import asyncio
import math
import logging
from dataclasses import dataclass
from fastapi import HTTPException
from app.pipeline.types import DocumentChunk

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RawHit:
    """仅为内部候选，未经当前正文核验不得发给模型或HTTP调用者。"""
    chunk: DocumentChunk
    score: float


class ChunkSearchService:
    """复用VectorIndexService客户端/索引；这里不调用模型、建索引或改源文。"""

    def __init__(self, vector, config):
        self.vector, self.config = vector, config

    async def _channel(self, query, vector, sources, *, semantic):
        """kNN.filter是预过滤；ES超时/部分成功不能返回假空列表。"""
        ids = [source.id for source in sources]
        scope = {"bool": {"filter": [{"terms": {"document_id": ids}}, {"term": {"doc_status": 1}}]}}
        k = self.config.rag_hybrid_top_k
        arguments = dict(index=self.vector.index, size=k, allow_partial_search_results=False,
            sort=[{"_score": "desc"}, {"chunk_id": "asc"}],
            source_includes=[name for name in DocumentChunk.model_fields if name != "embedding"])
        if not ids:
            arguments["query"] = {"match_none": {}}
        elif semantic:
            if (len(vector) != self.config.embedding_dimension or not any(vector)
                    or any(type(value) not in (int, float) or not math.isfinite(value)
                           or abs(value) > 3.4028234663852886e38 for value in vector)):
                raise ValueError("查询向量无效")
            arguments["knn"] = {"field": "embedding", "query_vector": list(vector), "k": k,
                                 "num_candidates": max(k * 10, 50), "filter": scope}
        else:
            arguments["query"] = {"bool": {"must": [{"multi_match": {"query": query,
                "fields": ["document_title^2", "content"], "analyzer": "ik_smart"}}], "filter": [scope]}}
        async with asyncio.timeout(self.config.query_timeout_seconds):
            response = await self.vector._client().search(**arguments)
        if response.get("timed_out") or response.get("_shards", {}).get("failed", 0):
            raise ValueError("ES partial result")
        hits = []
        for row in response["hits"]["hits"]:
            chunk = DocumentChunk.model_validate(row["_source"])
            score = row.get("_score")
            if (row["_id"] != chunk.chunk_id or type(score) not in (float, int) or not math.isfinite(score)):
                raise ValueError("ES candidate contract differs")
            hits.append(RawHit(chunk, float(score)))
        return hits

    async def search(self, query, vector, sources):
        """并行召回后检查每个结果；任一ES通道失败均明确503。"""
        operations = [self._channel(query, vector, sources, semantic=False)]
        if vector is not None:
            operations.append(self._channel(query, vector, sources, semantic=True))
        results = await asyncio.gather(*operations, return_exceptions=True)
        if any(isinstance(value, BaseException) for value in results):
            for channel, value in zip(("keyword", "vector"), results):
                if isinstance(value, BaseException):
                    logger.error("RAG ES channel failed: channel=%s error=%s", channel, type(value).__name__)
            raise HTTPException(503, "知识库检索暂时不可用") from None
        return results[0], results[1] if len(results) == 2 else []
