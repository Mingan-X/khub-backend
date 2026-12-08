"""博查公开搜索适配：独立凭据、有限响应、无自动重试或网页抓取。"""

import asyncio
import ipaddress
import json
import logging
import re
from urllib.parse import urlsplit
from fastapi import HTTPException

logger = logging.getLogger(__name__)


def public_url(value):
    """仅返回可公开导航的HTTP(S)链接；服务端不会请求结果网页。"""
    if not isinstance(value, str) or len(value) > 2048 or any(ord(c) < 33 for c in value) or "\\" in value:
        return None
    try:
        parsed = urlsplit(value)
        host = (parsed.hostname or "").lower()
        if parsed.scheme not in {"http", "https"} or not host or parsed.username or parsed.password:
            return None
        if host == "localhost" or host.endswith((".localhost", ".local", ".internal")) or "." not in host:
            return None
        try:
            if not ipaddress.ip_address(host).is_global:
                return None
        except ValueError:
            pass
        if parsed.port not in (None, 80, 443):
            return None
        return value
    except ValueError:
        return None


class WebSearchService:
    """只向固定博查端点发送模型query，不添加内部文档/历史；规则不保证零泄露。"""

    def __init__(self, client, config):
        self.client, self.config = client, config
        self.calls = self.failures = 0
        # 阻止本机已知凭据被意外转成query；绝不记录这些值。
        self.secrets = tuple(value.get_secret_value() for value in config.__dict__.values()
            if hasattr(value, "get_secret_value") and len(value.get_secret_value()) >= 8)

    @property
    def configured(self):
        key = self.config.bocha_api_key
        return bool(self.client and self.config.web_search_enabled and key and key.get_secret_value().strip())

    def validate_query(self, query):
        if (not isinstance(query, str) or not query.strip() or len(query) > 500
                or any(ord(c) < 32 for c in query)
                or any(secret in query for secret in self.secrets)
                or re.search(r"(?i)(?:bearer\s+\S+|sk-[a-z0-9_-]{12,}|(?:api[_-]?key|password|密码)\s*[:=]\s*\S+)", query)):
            raise HTTPException(422, "搜索词无效或包含凭据，已取消联网")
        return query.strip()

    async def search(self, query, count=5):
        """最多5条/512KiB响应；仅真实HTTP发出前计数，不复读上游错误。"""
        query = self.validate_query(query)
        if not self.configured:
            raise HTTPException(503, "联网搜索尚未配置或启用")
        if type(count) is not int or not 1 <= count <= 5:
            raise HTTPException(422, "搜索条数必须为1到5")
        self.calls += 1
        try:
            async with asyncio.timeout(self.config.web_search_timeout_seconds):
                async with self.client.stream("POST", "https://api.bochaai.com/v1/web-search",
                    headers={"Authorization": "Bearer " + self.config.bocha_api_key.get_secret_value().strip()},
                    json={"query": query, "freshness": "noLimit", "summary": True, "count": count},
                    timeout=self.config.web_search_timeout_seconds) as response:
                    response.raise_for_status()
                    raw = bytearray()
                    async for chunk in response.aiter_bytes():
                        raw.extend(chunk)
                        if len(raw) > 512 * 1024:
                            raise ValueError("搜索响应超预算")
                    body = json.loads(raw)
            if body.get("code") != 200 or not isinstance(body.get("data"), dict):
                raise ValueError("搜索返回结构无效")
            rows = body["data"].get("webPages", {}).get("value", [])
            if not isinstance(rows, list):
                raise ValueError("搜索结果无效")
            items = []
            for row in rows[:50]:
                url = public_url(row.get("url")) if isinstance(row, dict) else None
                title = row.get("name") if isinstance(row, dict) else None
                snippet = row.get("summary") or row.get("snippet") or "" if isinstance(row, dict) else ""
                if not url or not isinstance(title, str) or not title.strip() or not isinstance(snippet, str):
                    continue
                if any(item["url"] == url for item in items):
                    continue
                items.append({"title": title[:200], "url": url, "snippet": snippet[:1500]})
                if len(items) >= count:
                    break
            return {"query": query, "items": items}
        except Exception as exc:
            self.failures += 1
            logger.warning("Web search failed: error=%s", type(exc).__name__)
            raise HTTPException(502, "联网搜索暂时失败，本轮未完成") from None
