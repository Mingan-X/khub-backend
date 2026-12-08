"""ES 块索引业务层；协议与批写由 Elastic 官方 Python 包处理。"""

import asyncio
import math
import re
from datetime import datetime, timezone

from elasticsearch import AsyncElasticsearch, BadRequestError, NotFoundError
from elasticsearch.helpers import async_bulk

from app.core.config import Settings
from app.pipeline.types import DocumentChunk


class VectorIndexError(RuntimeError):
    """连接、映射或写入结果不满足要求；调用方必须将任务视为失败。"""


class VectorIndexInputError(ValueError):
    """输入块或 ID 不合法，在任何写入前拒绝。"""


class VectorIndexService:
    """保存已有向量的块；不调用模型，不读写 PG/Mongo，不确认 MQ。

    同 ID 写入会覆盖；本类不将一批写入当作整篇文档的原子重建。
    连接由生命周期工厂管理，索引名由 Settings 提供。
    """

    def __init__(self, client: AsyncElasticsearch | None, config: Settings) -> None:
        """保存客户端、索引名、模型标识及单次业务操作预算。"""
        self.client = client
        self.config = config
        self.index = config.elasticsearch_chunk_index

    def _client(self) -> AsyncElasticsearch:
        """取得共享客户端；禁用或关闭后明确失败，不静默跳过索引。"""
        if self.client is None:
            raise VectorIndexError("Elasticsearch 未启用或连接已释放")
        return self.client

    def _mapping(self) -> dict:
        """向量索引的根层字段；额外记录模型标识，防止同维不同模型混用。"""
        text = {"type": "text", "analyzer": "ik_max_word", "search_analyzer": "ik_smart"}
        properties = {
            name: {"type": "keyword"} for name in (
                "chunk_id", "document_id", "heading", "category_id", "author_id", "team_id",
            )
        }
        properties.update({
            "document_title": {**text, "fields": {"keyword": {"type": "keyword"}}},
            "content": text,
            "chunk_index": {"type": "integer"}, "total_chunks": {"type": "integer"},
            "is_public": {"type": "boolean"}, "doc_status": {"type": "integer"},
            "publish_time": {"type": "date"}, "indexed_at": {"type": "date"},
            "embedding": {"type": "dense_vector", "dims": self.config.embedding_dimension,
                          "index": True, "similarity": "cosine"},
        })
        return {
            "dynamic": "strict", "properties": properties,
            "_meta": {"schema_version": 1, "embedding_model": self.config.embedding_model,
                      "embedding_dimension": self.config.embedding_dimension},
        }

    async def initialize(self) -> None:
        """阶段1：连接 ES 9，创建或核对索引；错误映射禁止继续启动。"""
        client = self._client()
        expected = self._mapping()
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                info = await client.info()
                if str(info["version"]["number"]).split(".")[0] != "9":
                    raise VectorIndexError("当前方案要求 Elasticsearch 9.x")
                if not await client.indices.exists(index=self.index):
                    try:
                        await client.indices.create(
                            index=self.index, mappings=expected,
                            settings={"number_of_shards": 1, "number_of_replicas": 0,
                                      "refresh_interval": "5s",
                                      "index.mapping.exclude_source_vectors": False},
                        )
                    except BadRequestError as exc:
                        # 多实例同时建索引时，仍需读回并检查胜出者的映射。
                        if (not isinstance(exc.body, dict)
                                or exc.body.get("error", {}).get("type") != "resource_already_exists_exception"):
                            raise
                mapping = (await client.indices.get_mapping(index=self.index))[self.index]["mappings"]
                self._validate_mapping(mapping, expected)
        except VectorIndexError:
            raise
        except Exception as exc:
            raise VectorIndexError(f"ES 索引初始化失败：{type(exc).__name__}") from None

    def _validate_mapping(self, actual: dict, expected: dict) -> None:
        """校验字段类型、分词器、向量空间及严格字段规则，不自动迁移。"""
        if actual.get("_meta") != expected["_meta"] or actual.get("dynamic") != "strict":
            raise VectorIndexError("已有索引的模型标识或字段规则不匹配")
        fields = actual.get("properties", {})
        for name, wanted in expected["properties"].items():
            current = fields.get(name, {})
            for key, value in wanted.items():
                if current.get(key) != value:
                    raise VectorIndexError(f"已有索引字段不匹配：{name}.{key}")

    @staticmethod
    def _document_id(value: str) -> str:
        """只接受正 BIGINT 的 ASCII 字符串，供精确过滤使用。"""
        if (not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", value)
                or int(value) > 2**63 - 1):
            raise VectorIndexInputError("文档 ID 必须是正 BIGINT 字符串")
        return value

    def _actions(self, chunks: list[DocumentChunk]) -> list[dict]:
        """阶段2：整批校验后组装动作；错误输入不会造成先写入部分块。"""
        if not isinstance(chunks, list) or len(chunks) > 10000:
            raise VectorIndexInputError("输入必须是最多10000项的块列表")
        actions, seen = [], set()
        indexed_at = datetime.now(timezone.utc).isoformat()
        for chunk in chunks.copy():
            if not isinstance(chunk, DocumentChunk):
                raise VectorIndexInputError("每项必须是 DocumentChunk")
            self._document_id(chunk.document_id)
            if not re.fullmatch(r"[0-9a-f]{64}", chunk.chunk_id) or chunk.chunk_id in seen:
                raise VectorIndexInputError("块 ID 格式错误或批内重复")
            vector = chunk.embedding
            if vector is None or len(vector) != self.config.embedding_dimension:
                raise VectorIndexInputError("块必须携带正确维数的向量")
            if (any(type(value) not in (int, float) or not math.isfinite(value)
                    or abs(value) > 3.4028234663852886e38 for value in vector) or not any(vector)):
                raise VectorIndexInputError("向量必须是有限 float32 范围数值且不能全零")
            seen.add(chunk.chunk_id)
            source = chunk.model_dump(mode="json")
            source["indexed_at"] = indexed_at
            actions.append({"_op_type": "index", "_index": self.index,
                            "_id": chunk.chunk_id, "_source": source})
        return actions

    async def index_chunks(self, chunks: list[DocumentChunk]) -> int:
        """阶段3：调用 Elastic 批写 helper，全部确认成功才返回写入数。

        每个 HTTP 批次最多100块/5MiB；条目429重试交给 helper。
        refresh=wait_for 等待搜索可见，但批写仍不是跨块事务。
        """
        actions = self._actions(chunks)
        if not actions:
            return 0
        client = self._client()
        try:
            async with asyncio.timeout(self.config.elasticsearch_operation_timeout_seconds):
                success, failed = await async_bulk(
                    client, actions, stats_only=True, chunk_size=100,
                    max_chunk_bytes=5 * 1024 * 1024,
                    raise_on_error=True, raise_on_exception=True,
                    max_retries=2, initial_backoff=1, max_backoff=8,
                    retry_on_status=(429,), refresh="wait_for",
                )
        except Exception as exc:
            # SDK 异常可能带正文/向量；对外只暴露异常类型，保留失败语义。
            raise VectorIndexError(f"ES 块批写失败：{type(exc).__name__}") from None
        if failed or success != len(actions):
            raise VectorIndexError("ES 块批写未确认全部成功")
        return success

    async def get_chunk(self, chunk_id: str) -> dict | None:
        """阶段4：按稳定 ID 读取完整源记录；只有记录缺失返回 None。"""
        if not isinstance(chunk_id, str) or not re.fullmatch(r"[0-9a-f]{64}", chunk_id):
            raise VectorIndexInputError("块 ID 必须是64位小写 SHA-256")
        try:
            result = await self._client().get(
                index=self.index, id=chunk_id, source_exclude_vectors=False,
            )
            return result["_source"]
        except NotFoundError as exc:
            body = exc.body if isinstance(exc.body, dict) else {}
            error = body.get("error", {})
            kind = error.get("type") if isinstance(error, dict) else None
            if kind == "index_not_found_exception":
                raise VectorIndexError("ES 块索引不存在") from None
            if body.get("found") is False or kind == "document_missing_exception":
                return None
            raise VectorIndexError("ES 块读取返回了非记录缺失的404") from None
        except VectorIndexError:
            raise
        except Exception as exc:
            raise VectorIndexError(f"ES 块读取失败：{type(exc).__name__}") from None

    async def replace_document_chunks(self, document_id: str, chunks: list[DocumentChunk]) -> int:
        """写完本篇新块后清理多余旧块，避免7块变4块时残留末3块。

        调用方负责文档行锁和输入版本检查；ES 操作仍非原子事务。
        批写失败不会继续删除旧块，但可能已经覆盖了部分相同 ID。
        """
        document_id = self._document_id(document_id)
        self._actions(chunks)
        if any(chunk.document_id != document_id for chunk in chunks):
            raise VectorIndexInputError("替换输入包含其他文档的块")
        if not chunks:
            await self.delete_by_doc_id(document_id)
            return 0
        count = await self.index_chunks(chunks)
        try:
            result = await self._client().delete_by_query(
                index=self.index, refresh=True,
                query={"bool": {
                    "filter": [{"term": {"document_id": document_id}}],
                    "must_not": [{"ids": {"values": [chunk.chunk_id for chunk in chunks]}}],
                }},
            )
        except Exception as exc:
            raise VectorIndexError(f"ES 旧块清理失败：{type(exc).__name__}") from None
        self._deleted_count(result)
        return count

    @staticmethod
    def _deleted_count(result: dict) -> int:
        """统一检查删除结果；部分成功不能当整项操作完成。"""
        if result.get("timed_out") or result.get("failures") or result.get("version_conflicts", 0):
            raise VectorIndexError("ES 块删除存在超时、冲突或部分失败")
        deleted = result.get("deleted")
        if type(deleted) is not int or deleted < 0:
            raise VectorIndexError("ES 未返回有效删除数量")
        return deleted

    async def delete_by_doc_id(self, document_id: str) -> int:
        """按文档精确删除所有块；超时、冲突或部分失败均不算完成。"""
        document_id = self._document_id(document_id)
        try:
            result = await self._client().delete_by_query(
                index=self.index, query={"term": {"document_id": document_id}}, refresh=True,
            )
        except VectorIndexError:
            raise
        except Exception as exc:
            raise VectorIndexError(f"ES 块删除失败：{type(exc).__name__}") from None
        return self._deleted_count(result)

    async def check(self) -> dict[str, str]:
        """实际检查块索引的主分片可用性，不写数据或生成向量。"""
        if not self.config.elasticsearch_enabled:
            return {"status": "disabled"}
        try:
            result = await self._client().cluster.health(index=self.index)
        except VectorIndexError:
            raise
        except Exception as exc:
            raise VectorIndexError(f"ES 健康检查失败：{type(exc).__name__}") from None
        if result.get("timed_out") or result.get("status") not in {"green", "yellow"}:
            raise VectorIndexError("ES 块索引主分片不可用")
        return {"status": "ok", "index": self.index, "cluster": result["status"]}
