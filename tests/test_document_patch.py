"""PATCH 摘要边界的回归测试；只验证业务编排，不连接数据库。"""

import unittest
from unittest.mock import MagicMock, create_autospec

from sqlalchemy.ext.asyncio import AsyncSession

import app.services.document as document_service
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.repositories.document_content import DocumentContentRepository
from app.schemas.document import UpdateDocumentRequest


class DocumentPatchTests(unittest.IsolatedAsyncioTestCase):
    """验证 PATCH 如何转换成仓储参数及内存元数据变更。"""

    def setUp(self) -> None:
        """为每条测试准备独立文档和数据库协作者替身。"""
        self.doc = Document(
            id=123,
            title="test document",
            content_id="507f1f77bcf86cd799439011",
            summary="old summary",
            status=DocumentStatus.Draft,
            word_count=3,
            deleted=False,
        )

        # 模拟 PG 查询命中文档，不执行实际 SQL。
        self.db = MagicMock(spec=AsyncSession)
        query_result = MagicMock()
        query_result.one_or_none.return_value = self.doc
        self.db.scalars.return_value = query_result

        # 模拟事务退出，不吞掉业务函数可能抛出的异常。
        self.db.begin.return_value.__aexit__.return_value = False

        # 使用真实仓储接口的签名生成替身，不创建 Mongo 客户端。
        self.repository = create_autospec(
            DocumentContentRepository,
            instance=True,
        )
        self.repository.update.return_value = {
            "content": "hello Mongo PATCH",
        }
        self.repository.get_by_content_id.return_value = {
            "content": "hello Mongo PATCH",
        }

    async def test_summary_null_clears_preview(self) -> None:
        """null 清空元数据摘要，并转换为空字符串预览。"""
        payload = UpdateDocumentRequest.model_validate({"summary": None})

        result = await document_service.update_document(
            self.db, self.repository, self.doc.id, payload,
        )

        self.repository.update.assert_awaited_once_with(
            self.doc.content_id,
            content_summary="",
        )
        self.assertIsNone(self.doc.summary)
        self.assertEqual((result.document, result.source_content), (self.doc, "hello Mongo PATCH"))

    async def test_body_preserves_explicit_empty_summary(self) -> None:
        """正文配空字符串摘要时，不能用自动预览覆盖它。"""
        payload = UpdateDocumentRequest.model_validate({
            "content": "hello Mongo PATCH",
            "summary": "",
        })

        result = await document_service.update_document(
            self.db, self.repository, self.doc.id, payload,
        )

        self.repository.update.assert_awaited_once_with(
            self.doc.content_id,
            content="hello Mongo PATCH",
            content_summary="",
        )
        self.assertEqual(self.doc.summary, "")
        self.assertEqual((result.document, result.source_content), (self.doc, "hello Mongo PATCH"))

    async def test_empty_patch_reads_without_writing(self) -> None:
        """空请求只读正文，不更新 Mongo 或覆盖原元数据摘要。"""
        payload = UpdateDocumentRequest.model_validate({})

        result = await document_service.update_document(
            self.db, self.repository, self.doc.id, payload,
        )

        self.repository.update.assert_not_awaited()
        self.repository.get_by_content_id.assert_awaited_once_with(
            self.doc.content_id,
        )
        self.assertEqual(self.doc.summary, "old summary")
        self.assertEqual((result.document, result.source_content), (self.doc, "hello Mongo PATCH"))
