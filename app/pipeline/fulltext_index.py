"""V10 IK全文写入与有界查询；保留V4预览服务作历史合同兼容。"""

import asyncio
from fastapi import HTTPException

from app.pipeline.fulltext_document import FullTextDocument
from app.pipeline.search_index import SearchIndexService


class FullTextIndexService(SearchIndexService):
    """共享官方异步客户端；新mapping不兼容旧索引时拒绝启动。"""

    document_type = FullTextDocument

    @staticmethod
    def _mapping():
        """独立v2全文模式；原v1预览mapping不能原地切换分词器。"""
        mapping = SearchIndexService._mapping()
        mapping["_meta"] = {"schema_version": 2, "content": "fulltext", "source_key_version": 1}
        for field in ("title", "summary", "content"):
            mapping["properties"][field] = {"type": "text", "analyzer": "ik_max_word", "search_analyzer": "ik_smart"}
        mapping["properties"].update(sourceKey={"type": "keyword"}, bodyVersion={"type": "integer"})
        return mapping

    async def search(self, request, sources):
        """授权发布键在ES过滤中应用；不靠删当前页条目修补total。"""
        known = {source.id: source for source in sources}
        query = {"bool": {"must": [{"multi_match": {"query": request.keyword,
                 "fields": ["title^3", "summary^2", "content"], "analyzer": "ik_smart"}}],
                 "filter": [{"terms": {"sourceKey": [source.key for source in sources]}}]}}
        if not sources:
            query = {"match_none": {}}
        try:
            async with asyncio.timeout(self.config.query_timeout_seconds):
                result = await self._client().search(index=self.index,
                    from_=(request.page - 1) * request.page_size, size=request.page_size,
                    query=query, track_total_hits=True, allow_partial_search_results=False,
                    sort=[{"_score": "desc"}, {"id": "asc"}],
                    source_includes=["id", "sourceKey"],
                    highlight={"encoder": "html", "pre_tags": ["<em>"], "post_tags": ["</em>"], "fields": {
                        "title": {"number_of_fragments": 0},
                        "summary": {"fragment_size": 120, "number_of_fragments": 1},
                        "content": {"fragment_size": 160, "number_of_fragments": 3}}})
            if result.get("timed_out") or result.get("_shards", {}).get("failed", 0):
                raise ValueError("partial search")
            total = result["hits"]["total"]
            if not isinstance(total, dict) or total.get("relation") != "eq":
                raise ValueError("inexact total")
            items = []
            for hit in result["hits"]["hits"]:
                fields = hit["_source"]
                source = known.get(fields["id"])
                if source is None or fields.get("sourceKey") != source.key or hit["_id"] != source.id:
                    raise ValueError("unverified source")
                items.append({**source.metadata, "score": hit.get("_score") or 0,
                    "highlight": {field: hit.get("highlight", {}).get(field, []) for field in ("title", "summary", "content")}})
            return {"items": items, "total": total["value"], "page": request.page, "pageSize": request.page_size}
        except Exception:
            raise HTTPException(503, "全文搜索暂时不可用") from None
