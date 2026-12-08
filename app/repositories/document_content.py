from datetime import UTC, datetime
from typing import Any

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import ASCENDING, ReturnDocument
from pymongo.asynchronous.collection import AsyncCollection
from collections.abc import Sequence
from app.schemas.image_asset import ImageAsset

class DocumentContentRepository:
    """封装 document_content 集合的正文读写。

    Repository 只接收 collection，不负责创建或关闭 Mongo 客户端。
    客户端生命周期由 FastAPI lifespan 管理。
    """

    def __init__(self, collection: AsyncCollection) -> None:
        self.collection = collection

    async def ensure_indexes(self) -> None:
        """创建正文关联和软删除索引；重复执行安全。"""
        await self.collection.create_index(
            [("documentId", ASCENDING)],
            unique=True,
            name="uq_document_id",
        )
        await self.collection.create_index(
            [("deleted", ASCENDING)],
            name="ix_deleted",
        )

    async def create(
        self,
        *,
        document_id: int,
        content: str,
        content_summary: str = "",
        image_assets: Sequence[ImageAsset] = (),
    ) -> str:
        """插入正文，返回 Mongo ObjectId 字符串。"""
        now = datetime.now(UTC)

        result = await self.collection.insert_one(
            {
                "documentId": str(document_id),
                "content": content,
                "contentLength": len(content),
                "contentSummary": content_summary,
                "version": 1,
                "deleted": False,
                "createdAt": now,
                "updatedAt": now,
                "image_assets": [
                    asset.model_dump(mode="json")
                    for asset in image_assets
                ],
            }
        )

        return str(result.inserted_id)

    async def delete_created(
        self,
        *,
        content_id: str,
        document_id: int,
    ) -> bool:
        """删除本次创建流程刚插入的正文，仅用于失败补偿。

        这里使用 Mongo _id 和 documentId 双重条件，避免误删
        其他文档的正文。正常业务删除仍然使用 soft_delete()。

        Args:
            content_id: create() 返回的 Mongo ObjectId 字符串。
            document_id: 本次创建使用的 PG 文档 ID。

        Returns:
            实际删除一条记录时返回 True，否则返回 False。
        """
        try:
            object_id = ObjectId(content_id)
        except (InvalidId, TypeError):
            return False

        result = await self.collection.delete_one(
            {
                "_id": object_id,
                "documentId": str(document_id),
            }
        )
        return result.deleted_count == 1

    async def get_by_document_id(
        self,
        document_id: int,
        *,
        include_deleted: bool = False,
    ) -> dict[str, Any] | None:
        """按 PG 文档 ID 查询正文，默认隐藏软删除记录。"""
        query: dict[str, Any] = {
            "documentId": str(document_id),
        }

        if not include_deleted:
            query["deleted"] = False

        document = await self.collection.find_one(query)
        return self._normalize(document)

    async def get_by_content_id(
        self,
        content_id: str,
        *,
        include_deleted: bool = False,
    ) -> dict[str, Any] | None:
        """按 PG content_id 对应的 Mongo ObjectId 查询正文。"""
        try:
            object_id = ObjectId(content_id)
        except (InvalidId, TypeError):
            return None

        query: dict[str, Any] = {"_id": object_id}

        if not include_deleted:
            query["deleted"] = False

        document = await self.collection.find_one(query)
        return self._normalize(document)

    async def update(
      self,
      content_id: str,
      *,
      content: str | None = None,
      content_summary: str | None = None,
  ) -> dict[str, Any] | None:
      """根据提供的字段更新正文记录。

      Args:
          content_id: Mongo ObjectId的字符串表示。
          content: None表示不修改；提供字符串时修改正文并增加版本。
          content_summary: None表示不修改；空字符串表示清空摘要。

      Returns:
          更新后的记录。
          没有提供业务字段时返回原记录，不写数据库。
          记录不存在或已软删除时返回None。
      """
      try:
          object_id = ObjectId(content_id)
      except (InvalidId, TypeError):
          return None

      # 空更新只读取，不刷新更新时间，也不增加版本。
      if content is None and content_summary is None:
          return await self.get_by_content_id(content_id)

      # 走到这里，说明至少提供了正文或摘要。
      changes: dict[str, Any] = {
          "updatedAt": datetime.now(UTC),
      }

      if content is not None:
          changes["content"] = content
          changes["contentLength"] = len(content)

      if content_summary is not None:
          changes["contentSummary"] = content_summary

      # $set只设置本次需要修改的字段，其他字段保持。
      update_document: dict[str, Any] = {
          "$set": changes,
      }

      # 仅提交正文时增加版本；只修改摘要不增加。
      if content is not None:
          update_document["$inc"] = {"version": 1}

      document = await self.collection.find_one_and_update(
          {"_id": object_id, "deleted": False},
          update_document,
          return_document=ReturnDocument.AFTER,
      )

      return self._normalize(document)

    async def soft_delete(self, content_id: str) -> bool:
        """软删除正文，返回是否实际修改了一条记录。"""
        try:
            object_id = ObjectId(content_id)
        except (InvalidId, TypeError):
            return False

        result = await self.collection.update_one(
            {"_id": object_id, "deleted": False},
            {
                "$set": {
                    "deleted": True,
                    "updatedAt": datetime.now(UTC),
                }
            },
        )

        return result.modified_count == 1

    @staticmethod
    def _normalize(
        document: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        """把 Mongo ObjectId 转成字符串，便于 PG/API 边界使用。"""
        if document is None:
            return None

        normalized = dict(document)
        normalized["_id"] = str(normalized["_id"])
        return normalized
