"""文档级 Elasticsearch 索引写入与删除；不提供搜索查询 API。"""

import asyncio
from datetime import datetime, timezone

from elasticsearch import AsyncElasticsearch, BadRequestError, NotFoundError

from app.core.config import Settings
from app.pipeline.search_document import SearchDocument, validate_document_id


class SearchIndexError(RuntimeError):
    """搜索索引操作未完成；消费者必须失败，不得静默 ACK。"""


class SearchIndexService:
    """一篇文档一条 ES 记录，与向量服务共享 Elastic 客户端生命周期。"""

    document_type = SearchDocument

    def __init__(self, client: AsyncElasticsearch | None, config: Settings) -> None:
        self.client = client
        self.config = config
        self.index = config.elasticsearch_document_index

    def _client(self) -> AsyncElasticsearch:
        """禁用和已关闭属于失败，避免误报告索引任务完成。"""
        if self.client is None:
            raise SearchIndexError("Elasticsearch 未启用或连接已释放")
        return self.client

    @staticmethod
    def _mapping() -> dict:
        """显式声明索引字段类型并拒绝未知字段，避免动态映射产生类型冲突。"""
        properties = {name: {"type": "keyword"} for name in ("id", "tags", "categoryId", "authorId")}
        properties.update({name: {"type": "text"} for name in ("title", "summary", "content")})
        properties.update({name: {"type": "integer"} for name in ("status", "viewCount", "likeCount", "commentCount")})
        properties.update({name: {"type": "date"} for name in ("publishTime", "createdAt", "updatedAt", "indexedAt")})
        properties["isPublic"] = {"type": "boolean"}
        return {"dynamic": "strict", "properties": properties,
                "_meta": {"schema_version": 1, "content_preview_utf16_units": 1000}}

    async def initialize(self) -> None:
        """只创建缺失索引或核对已有 mapping；不改已有索引的数据与映射。"""
        expected = self._mapping()
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                client = self._client()
                if str((await client.info())["version"]["number"]).split(".")[0] != "9":
                    raise SearchIndexError("当前方案要求 Elasticsearch 9.x")
                if not await client.indices.exists(index=self.index):
                    try:
                        await client.indices.create(
                            index=self.index, mappings=expected,
                            settings={"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "5s"},
                        )
                    except BadRequestError as exc:
                        error = exc.body.get("error") if isinstance(exc.body, dict) else None
                        if not isinstance(error, dict) or error.get("type") != "resource_already_exists_exception":
                            raise
                actual = (await client.indices.get_mapping(index=self.index))[self.index]["mappings"]
                if actual.get("dynamic") != expected["dynamic"] or actual.get("_meta") != expected["_meta"]:
                    raise SearchIndexError("已有搜索索引的字段规则或快照范围不匹配")
                for name, wanted in expected["properties"].items():
                    if actual.get("properties", {}).get(name) != wanted:
                        raise SearchIndexError(f"已有搜索索引字段不匹配：{name}")
        except SearchIndexError:
            raise
        except Exception as exc:
            raise SearchIndexError(f"ES 搜索索引初始化失败：{type(exc).__name__}") from None

    async def index_document(self, document: SearchDocument) -> str:
        """校验冻结快照、转成 camelCase JSON 并覆盖同 ID；成功返回 ID。"""
        if not isinstance(document, self.document_type):
            raise ValueError("搜索写入模型不符合当前索引版本")
        source = document.model_dump(mode="json", by_alias=True)
        source["indexedAt"] = datetime.now(timezone.utc).isoformat()
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                result = await self._client().index(index=self.index, id=document.id, document=source, refresh=True)
        except SearchIndexError:
            raise
        except Exception as exc:
            raise SearchIndexError(f"ES 搜索写入失败：{type(exc).__name__}") from None
        if result.get("result") not in {"created", "updated"} or result.get("_shards", {}).get("failed", 0):
            raise SearchIndexError("ES 搜索写入未确认全部成功")
        return document.id

    @staticmethod
    def _is_missing_document(exc: NotFoundError) -> bool:
        """记录缺失可幂等成功；索引缺失或其他 404 仍为基础设施故障。"""
        body = exc.body if isinstance(exc.body, dict) else {}
        return ("error" not in body and (body.get("found") is False or body.get("result") == "not_found"))

    async def delete_document(self, document_id: str) -> bool:
        """精确删一篇；返回本次是否删到记录。缺失幂等，其他错误传播。"""
        document_id = validate_document_id(document_id)
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                result = await self._client().delete(index=self.index, id=document_id, refresh=True)
        except NotFoundError as exc:
            if self._is_missing_document(exc):
                return False
            raise SearchIndexError("ES 搜索删除返回非记录缺失的404") from None
        except SearchIndexError:
            raise
        except Exception as exc:
            raise SearchIndexError(f"ES 搜索删除失败：{type(exc).__name__}") from None
        if result.get("result") != "deleted" or result.get("_shards", {}).get("failed", 0):
            raise SearchIndexError("ES 搜索删除未确认全部成功")
        return True

    async def get_document(self, document_id: str) -> dict | None:
        """内部读回与验收用途，未注册为搜索 API；只有记录缺失返回 None。"""
        document_id = validate_document_id(document_id)
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                return (await self._client().get(index=self.index, id=document_id))["_source"]
        except NotFoundError as exc:
            if self._is_missing_document(exc):
                return None
            raise SearchIndexError("ES 搜索读取返回非记录缺失的404") from None
        except SearchIndexError:
            raise
        except Exception as exc:
            raise SearchIndexError(f"ES 搜索读取失败：{type(exc).__name__}") from None

    async def check(self) -> dict[str, str]:
        """实际检查文档索引主分片，失败返回上层 503。"""
        if not self.config.elasticsearch_enabled:
            return {"status": "disabled"}
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                result = await self._client().cluster.health(index=self.index)
        except SearchIndexError:
            raise
        except Exception as exc:
            raise SearchIndexError(f"ES 搜索健康检查失败：{type(exc).__name__}") from None
        if result.get("timed_out") or result.get("status") not in {"green", "yellow"}:
            raise SearchIndexError("ES 搜索索引主分片不可用")
        return {"status": "ok", "index": self.index, "cluster": result["status"]}
