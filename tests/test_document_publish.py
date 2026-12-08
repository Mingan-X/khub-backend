import copy
import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
from botocore.exceptions import ClientError
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.documents import router, get_document_require_approval
from app.api.auth import get_current_user
from app.core.security import Principal, ADMIN
from app.core.db import get_db
from app.core.mongo import get_document_content_repository
from app.core.rabbitmq import get_rabbitmq
from app.core.storage import get_object_storage
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.mq.rabbitmq import RabbitMQError
from app.services.document import publish_document


class PublishTests(unittest.IsolatedAsyncioTestCase):
    """用实际路由和服务检查事务、响应及投递失败边界。"""

    def setUp(self):
        """构造独立数据库协作者替身，保留真实业务编排。"""
        self.doc = Document(id=123, title="Publish test", content_id="507f1f77bcf86cd799439011",
                            status=DocumentStatus.Draft, deleted=False, word_count=3,
                            view_count=0, like_count=0, comment_count=0, favourite_count=0,
                            is_public=False, created_at=datetime(2026, 11, 16, 19))
        self.body = {"documentId": "123", "content": "# Publish test\n", "version": 1,
                     "image_assets": []}
        self.repository = SimpleNamespace(get_by_content_id=AsyncMock(side_effect=lambda _: self.body),
                                          update=AsyncMock())
        self.storage = SimpleNamespace(create_download_url=AsyncMock(return_value="https://storage.test/image"))
        self.db = MagicMock(spec=AsyncSession)
        self.query = MagicMock()
        self.query.one_or_none.side_effect = lambda: self.doc
        self.db.scalars.return_value = self.query
        self.committed = False
        self.in_transaction = False

        async def enter():
            self.in_transaction = True

        async def leave(exc_type, exc, traceback):
            self.in_transaction = False
            self.committed = exc_type is None
            return False

        async def refresh(doc):
            doc.publish_time = datetime(2026, 11, 16, 20, 0)
            doc.updated_at = doc.publish_time

        self.db.begin.return_value.__aenter__.side_effect = enter
        self.db.begin.return_value.__aexit__.side_effect = leave
        self.db.refresh.side_effect = refresh

        async def send(task):
            self.assertTrue(self.committed)
            self.assertFalse(self.in_transaction)

        self.rabbitmq = SimpleNamespace(publish=AsyncMock(side_effect=send))
        self.app = FastAPI()
        self.app.include_router(router)
        self.app.dependency_overrides[get_current_user] = lambda: Principal(999, "tester", None, (ADMIN,), "internal-test")

        async def database():
            yield self.db

        self.app.dependency_overrides[get_db] = database
        self.app.dependency_overrides[get_document_content_repository] = lambda: self.repository
        self.app.dependency_overrides[get_object_storage] = lambda: self.storage
        self.app.dependency_overrides[get_rabbitmq] = lambda: self.rabbitmq
        self.app.dependency_overrides[get_document_require_approval] = lambda: False

    async def request(self, path="/documents/123/publish"):
        """通过 ASGI 调用真实发布路由。"""
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://test") as api:
            return await api.put(path)

    async def test_success_commits_before_send_and_preserves_mongo(self):
        """提交成功才投递，Mongo 正文和版本保持原值。"""
        before = copy.deepcopy(self.body)
        response = await self.request()
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["id"], "123")
        self.assertEqual(data["status"], 1)
        self.assertEqual(data["indexTaskStatus"], "queued")
        self.assertIsNone(data["indexTaskError"])
        task = self.rabbitmq.publish.await_args_list[0].args[0]
        self.assertEqual(str(task.task_id), data["indexTaskId"])
        self.assertEqual(task.document_ids, ["123"])
        self.assertEqual(self.body, before)
        self.repository.update.assert_not_awaited()
        self.assertEqual(response.headers["cache-control"], "private, no-store")

    async def test_repeat_publish_creates_a_new_task(self):
        """再次发布仍允许，创建新的任务 UUID。"""
        first = await self.request()
        second = await self.request()
        self.assertEqual(second.status_code, 200)
        self.assertNotEqual(first.json()["indexTaskId"], second.json()["indexTaskId"])
        self.assertEqual(self.rabbitmq.publish.await_count, 6)

    async def test_mq_failure_returns_unconfirmed_and_keeps_published(self):
        """投递未确认不会撤销已提交的发布状态。"""
        self.rabbitmq.publish.side_effect = RabbitMQError("RabbitMQ unavailable")
        with self.assertLogs("app.services.document", level="WARNING"):
            response = await self.request()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["indexTaskStatus"], "unconfirmed")
        self.assertTrue(response.json()["indexTaskError"])
        self.assertEqual(self.doc.status, DocumentStatus.Published)
        self.assertTrue(self.committed)

    async def test_missing_document_returns_404_without_send(self):
        """文档未找到时不读取正文、不投递任务。"""
        self.doc = None
        self.assertEqual((await self.request()).status_code, 404)
        self.repository.get_by_content_id.assert_not_awaited()
        self.rabbitmq.publish.assert_not_awaited()

    async def test_archived_document_can_publish_in_no_approval_mode(self):
        """V6 免审模式允许归档稿恢复；需审模式由新测试覆盖。"""
        self.doc.status = DocumentStatus.Archived
        self.assertEqual((await self.request()).status_code, 200)
        self.assertEqual(self.doc.status, DocumentStatus.Published)
        self.assertEqual(self.rabbitmq.publish.await_count, 3)

    async def test_missing_or_empty_content_is_rejected_before_commit(self):
        """正文缺失或空白不提交发布状态。"""
        for body, status in ((None, 409), ({**self.body, "content": "  \n"}, 400)):
            self.body = body
            response = await self.request()
            self.assertEqual(response.status_code, status)
            self.assertEqual(self.doc.status, DocumentStatus.Draft)
            self.assertFalse(self.committed)
        self.rabbitmq.publish.assert_not_awaited()

    async def test_corrupt_relation_or_content_type_returns_server_error(self):
        """已存数据损坏以服务器错误返回，不投递任务。"""
        valid = copy.deepcopy(self.body)
        for changes in ({"documentId": "999"}, {"content": 123}, {"image_assets": "bad"}):
            self.body = {**valid, **changes}
            self.assertEqual((await self.request()).status_code, 500)
            self.assertEqual(self.doc.status, DocumentStatus.Draft)
        self.rabbitmq.publish.assert_not_awaited()

    def add_image(self):
        """增加一条当前文档拥有的图片绑定。"""
        self.body["content"] = "![logo](asset://" + "a" * 32 + ")"
        self.body["image_assets"] = [{"id": "a" * 32, "bucket": "private",
                                      "key": "documents/logo.png", "content_type": "image/png"}]

    async def test_images_are_rendered_without_changing_source(self):
        """展示图片签名，源正文保持稳定资源 ID。"""
        self.add_image()
        before = copy.deepcopy(self.body)
        response = await self.request()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["sourceContent"], before["content"])
        self.assertIn("https://storage.test/image", response.json()["content"])
        self.assertEqual(self.body, before)
        self.storage.create_download_url.assert_awaited_once_with(
            "documents/logo.png", bucket="private", disposition="inline",
        )

    async def test_signing_failure_does_not_commit_or_send(self):
        """图片签名错误在 PG 提交前暴露。"""
        self.add_image()
        self.storage.create_download_url.side_effect = ClientError({"Error": {"Code": "Unavailable"}}, "GetObject")
        self.assertEqual((await self.request()).status_code, 503)
        self.assertFalse(self.committed)
        self.assertEqual(self.doc.status, DocumentStatus.Draft)
        self.rabbitmq.publish.assert_not_awaited()

    async def test_flush_or_commit_failure_never_sends_task(self):
        """SQL 执行或事务提交失败都不能投递任务。"""
        for phase in ("flush", "commit"):
            self.setUp()
            if phase == "flush":
                self.db.flush.side_effect = RuntimeError("SQL failed")
            else:
                self.db.begin.return_value.__aexit__.side_effect = RuntimeError("Commit failed")
            with self.assertRaises(RuntimeError):
                await publish_document(self.db, self.repository, self.storage, self.rabbitmq, 123,
                                       require_approval=False)
            self.rabbitmq.publish.assert_not_awaited()

    async def test_invalid_path_id_is_rejected_without_database_call(self):
        """路径 ID 校验失败不进入数据库查询。"""
        for value in ("0", "-1", str(2**63), "invalid"):
            self.assertEqual((await self.request(f"/documents/{value}/publish")).status_code, 422)
        self.db.scalars.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
