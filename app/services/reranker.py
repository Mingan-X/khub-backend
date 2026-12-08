"""百炼原生qwen3-rerank适配；失败保留RRF顺序，不能伪称精排成功。"""

import asyncio
import logging
import math
from dataclasses import replace

logger = logging.getLogger(__name__)


class RerankerService:
    """HTTP连接由lifespan管理；配置/Key只来自独立重排字段。"""

    def __init__(self, client, config):
        self.client, self.config = client, config
        self.calls = self.failures = 0
        self.last_error = None
        self.last_usage = None

    @property
    def configured(self):
        """配置完整不代表额度可用；真实调用结果另记录。"""
        return bool(self.client is not None and self.config.rerank_base_url
                    and self.config.rerank_api_key and self.config.rerank_api_key.get_secret_value().strip())

    @staticmethod
    def document(hit):
        """只接收已核验段落；保留标题、章节、正文及 2000 字符预算。"""
        text = "\n".join(part for part in (hit.document_title, hit.heading, hit.content) if part).strip()
        return text if len(text) <= 2000 else text[:2000] + "..."

    async def rerank(self, query, candidates, top_n):
        """兼容两种供应商响应格式、逐项剔除越界索引和供应商顺序；取消不降级。"""
        if not candidates:
            return [], "no-candidates"
        if not self.config.rag_rerank_enabled:
            return candidates[:top_n], "disabled"
        if not self.configured:
            return candidates[:top_n], "not-configured"
        self.calls += 1
        self.last_error = None
        self.last_usage = None
        try:
            async with asyncio.timeout(self.config.rag_rerank_timeout_seconds):
                response = await self.client.post(
                    self.config.rerank_base_url + "/api/v1/services/rerank/text-rerank/text-rerank",
                    headers={"Authorization": "Bearer " + self.config.rerank_api_key.get_secret_value().strip()},
                    json={"model": self.config.rag_rerank_model,
                          "input": {"query": query, "documents": [self.document(row.hit) for row in candidates]},
                          "parameters": {"top_n": min(top_n, len(candidates)), "return_documents": False}},
                    timeout=self.config.rag_rerank_timeout_seconds,
                )
                response.raise_for_status()
                body = response.json()
            output = body.get("output")
            rows = output.get("results") if isinstance(output, dict) else None
            if rows is None:
                rows = body.get("results")
            if not isinstance(rows, list) or not rows:
                raise ValueError("重排数量无效")
            result = []
            for item in rows:
                index, score = item["index"], item["relevance_score"]
                if type(index) is not int:
                    raise ValueError("重排索引类型无效")
                if index < 0 or index >= len(candidates):
                    continue
                if type(score) not in (int, float) or not math.isfinite(score):
                    raise ValueError("重排索引或分数无效")
                original = candidates[index]
                result.append(replace(original, hit=original.hit.model_copy(update={"score": float(score)})))
            if not result:
                raise ValueError("重排无有效索引")
            # 不把不同得分尺度混合；bm25Score/vectorScore保持各自原值。
            self.last_usage = body.get("usage") if isinstance(body.get("usage"), dict) else None
            return result, "applied"
        except Exception as exc:
            self.failures += 1
            self.last_error = type(exc).__name__
            logger.warning("RAG rerank fallback: error=%s candidates=%s", self.last_error, len(candidates))
            return candidates[:top_n], "fallback"
