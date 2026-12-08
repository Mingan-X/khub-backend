"""V6 实际路由/服务的状态与失败边界；PG/Mongo/MQ 协作者为替身。

数据库行锁和唯一约束的实际并发效果另由 verify_v6.py 在真实 PG 验收。
"""

import asyncio
import copy
import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from fastapi import FastAPI
from pydantic import ValidationError
from pymongo.errors import ConnectionFailure
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateIndex, CreateTable

from app.api.documents import router, get_document_require_approval
from app.api.auth import get_current_user
from app.core.security import Principal, ADMIN
from app.core.config import Settings
from app.core.db import get_db
from app.core.mongo import get_document_content_repository
from app.core.rabbitmq import get_rabbitmq
from app.core.storage import get_object_storage
from app.models.document import Document
from app.models.document_review import DocumentReview
from app.models.document_status import DocumentStatus, REVIEW_PROTECTED_FIELDS
from app.mq.rabbitmq import RabbitMQError
from app.schemas.review import QueryReviewTasksRequest, ReviewDecisionRequest, RejectReviewRequest


class ReviewFixture:
    """记录事务和投递顺序；异常时仅回滚 PG，Mongo 不伪造跨库事务。"""

    def __init__(self):
        self.doc = Document(id=123, title="Policy", content_id="507f1f77bcf86cd799439011",
                            status=0, deleted=False, word_count=3, summary=None, is_public=False,
                            view_count=0, like_count=0, comment_count=0, favourite_count=0,
                            created_at=datetime(2026, 11, 18), updated_at=datetime(2026, 11, 18))
        self.review = None
        self.body = {"documentId": "123", "content": "# Policy\nApproved content", "version": 1, "image_assets": []}
        self.events = []
        self.active = False
        self.approval = True
        self.db = MagicMock(spec=AsyncSession)
        self.db.begin.return_value.__aenter__.side_effect = self.enter
        self.db.begin.return_value.__aexit__.side_effect = self.leave
        self.db.scalars.side_effect = self.scalars
        self.db.execute.side_effect = self.execute
        self.db.refresh.side_effect = self.refresh
        self.db.flush.side_effect = self.flush
        self.db.add.side_effect = self.add
        self.repository = SimpleNamespace(get_by_content_id=AsyncMock(side_effect=lambda _: self.body),
            update=AsyncMock(side_effect=self.update_body), soft_delete=AsyncMock(side_effect=self.delete_body),
            create=AsyncMock(side_effect=self.create_body), delete_created=AsyncMock(return_value=True))
        self.storage = SimpleNamespace(
            create_download_url=AsyncMock(return_value="https://storage.test/image"),
            client=SimpleNamespace(meta=SimpleNamespace(endpoint_url="https://storage.test")),
        )
        self.mq = SimpleNamespace(publish=AsyncMock(side_effect=self.send))
        self.app = FastAPI()
        self.app.include_router(router)
        from app.services.visibility import VisibilityService
        self.db.__aenter__.return_value = self.db
        self.app.state.visibility_service = VisibilityService(lambda: self.db, self.repository,
            None, None, None, None, None)
        self.actor = Principal(999, "tester", "Tester", (ADMIN,), "internal-test")
        self.app.dependency_overrides[get_current_user] = lambda: self.actor
        self.db.get.side_effect = lambda model, identifier: self.doc
        async def database():
            yield self.db
        self.app.dependency_overrides[get_db] = database
        self.app.dependency_overrides[get_document_content_repository] = lambda: self.repository
        self.app.dependency_overrides[get_object_storage] = lambda: self.storage
        self.app.dependency_overrides[get_rabbitmq] = lambda: self.mq
        self.app.dependency_overrides[get_document_require_approval] = lambda: self.approval

    async def enter(self):
        self.active = True
        self.snapshot = copy.deepcopy((self.doc, self.review))
        self.events.append("begin")

    async def leave(self, kind, error, traceback):
        self.active = False
        if kind:
            self.doc, self.review = self.snapshot
            self.events.append("rollback")
        else:
            await self.flush()
            self.events.append("commit")
        return False

    def add(self, entity):
        if isinstance(entity, DocumentReview):
            self.review = entity
        else:
            self.doc = entity

    async def refresh(self, doc):
        doc.updated_at = datetime(2026, 11, 18, 12)
        if doc.status == 1 and not isinstance(doc.publish_time, datetime):
            doc.publish_time = datetime(2026, 11, 18, 12)

    async def flush(self):
        if self.doc is not None:
            for name in ("view_count", "like_count", "comment_count", "favourite_count"):
                if getattr(self.doc, name) is None:
                    setattr(self.doc, name, 0)
            if self.doc.created_at is None:
                self.doc.created_at = datetime(2026, 11, 18)
            if self.doc.updated_at is None:
                self.doc.updated_at = self.doc.created_at
        if self.review is not None:
            if self.review.created_at is None:
                self.review.created_at = datetime(2026, 11, 18, 11)
            if self.review.review_result is not None and not isinstance(self.review.reviewed_at, datetime):
                self.review.reviewed_at = datetime(2026, 11, 18, 12)

    def matching_review(self, statement):
        if self.review is None:
            return None
        sql = str(statement.compile(dialect=postgresql.dialect()))
        params = statement.compile().params
        if "JOIN kh_document" in sql and (self.doc is None or self.doc.deleted or self.doc.status != 3):
            return None
        if "review_result IS NULL" in sql and self.review.review_result is not None:
            return None
        if "review_result_1" in params and self.review.review_result != params["review_result_1"]:
            return None
        if "document_id_1" in params and self.review.document_id != params["document_id_1"]:
            return None
        if "id_1" in params and self.review.id != params["id_1"]:
            return None
        return self.review

    async def scalars(self, statement):
        entity = statement.column_descriptions[0]["entity"]
        if entity is Document:
            if statement._for_update_arg is not None:
                self.events.append("doc-lock")
            row = self.doc if self.doc is not None and not self.doc.deleted else None
        else:
            if statement._for_update_arg is not None:
                self.events.append("review-lock")
            row = self.matching_review(statement)
        result = MagicMock()
        result.one_or_none.return_value = row
        result.all.return_value = [] if row is None else [row]
        return result

    async def execute(self, statement):
        result = MagicMock()
        if statement.is_update:
            if self.doc is None or self.doc.deleted:
                result.one_or_none.return_value = None
            else:
                self.doc.deleted = True
                result.one_or_none.return_value = (self.doc.id, self.doc.content_id)
        elif "count(" in str(statement):
            result.scalar_one.return_value = int(self.matching_review(statement) is not None)
        else:
            result.scalar_one_or_none.return_value = None if self.review is None else self.review.document_id
        return result

    async def update_body(self, content_id, **changes):
        self.events.append("mongo-write")
        if "content" in changes:
            self.body["content"] = changes["content"]
            self.body["version"] += 1
        return self.body

    async def delete_body(self, content_id):
        self.events.append("mongo-delete")
        return True

    async def create_body(self, **changes):
        self.body = {"documentId": str(changes["document_id"]), "content": changes["content"],
                     "version": 1, "image_assets": []}
        return "507f1f77bcf86cd799439011"

    async def send(self, task):
        assert not self.active and "commit" in self.events
        self.events.append("mq-send")

    def pending(self):
        self.doc.status = 3
        self.review = DocumentReview(id=321, document_id=123, before_status=0, source_version=1,
                                     review_result=None, created_at=datetime(2026, 11, 18, 11))

    async def request(self, method, suffix, **kwargs):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://test") as client:
            return await client.request(method, "/documents" + suffix, **kwargs)


class ReviewContractTests(unittest.TestCase):
    def test_approval_defaults_true_without_env(self):
        self.assertTrue(Settings(_env_file=None, mongo_uri="mongodb://localhost").document_require_approval)

    def test_query_rejects_unknown_status_and_page_bounds(self):
        for values in ({"status": "all"}, {"page": 0}, {"pageSize": 101}):
            with self.assertRaises(ValidationError):
                QueryReviewTasksRequest.model_validate(values)

    def test_reviewer_bigint_and_extra_fields(self):
        for values in ({"reviewerId": "0"}, {"reviewerId": "-1"}, {"reviewerId": str(2**63)}, {"admin": True}):
            with self.assertRaises(ValidationError):
                ReviewDecisionRequest.model_validate(values)

    def test_reject_requires_nonblank_comment(self):
        for values in ({}, {"reviewComment": " \n"}, {"reviewComment": None}):
            with self.assertRaises(ValidationError):
                RejectReviewRequest.model_validate(values)
        self.assertEqual(RejectReviewRequest(reviewComment="  补充来源  ").review_comment, "补充来源")

    def test_ddl_has_unique_pending_and_decision_checks(self):
        ddl = str(CreateTable(DocumentReview.__table__).compile(dialect=postgresql.dialect()))
        index = next(i for i in DocumentReview.__table__.indexes if i.name == "uq_review_one_pending")
        self.assertIn("reviewed_at IS NULL", ddl)
        self.assertIn("source_version >= 1", ddl)
        self.assertIn("UNIQUE", str(CreateIndex(index).compile(dialect=postgresql.dialect())))
        self.assertIn("WHERE review_result IS NULL", str(CreateIndex(index).compile(dialect=postgresql.dialect())))


class ReviewBehaviorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.f = ReviewFixture()

    async def test_publish_default_enters_pending_without_task_ids(self):
        f = self.f
        response = await f.request("PUT", "/123/publish")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], 3)
        for name in ("index", "search", "kg"):
            self.assertIsNone(response.json()[name + "TaskId"])
            self.assertIsNone(response.json()[name + "TaskStatus"])
        self.assertEqual(f.review.source_version, 1)
        f.mq.publish.assert_not_awaited()
        f.repository.update.assert_not_awaited()

    async def test_explicit_submit_still_reviews_when_switch_false(self):
        self.f.approval = False
        self.assertEqual((await self.f.request("POST", "/123/reviews/submit")).json()["status"], 3)
        self.f.mq.publish.assert_not_awaited()

    async def test_published_submit_commits_then_cleans_all_three(self):
        f = self.f
        f.doc.status = 1
        data = (await f.request("POST", "/123/reviews/submit")).json()
        self.assertEqual(data["status"], 3)
        self.assertEqual(f.review.before_status, 1)
        self.assertEqual(set(data["cleanupTasks"]), {"rag", "search", "kg"})
        self.assertTrue(all(v["status"] == "queued" for v in data["cleanupTasks"].values()))
        self.assertLess(f.events.index("commit"), f.events.index("mq-send"))

    async def test_archived_publish_enters_review(self):
        self.f.doc.status = 2
        self.assertEqual((await self.f.request("PUT", "/123/publish")).json()["status"], 3)
        self.assertEqual(self.f.review.before_status, 2)
        self.f.mq.publish.assert_not_awaited()

    async def test_pending_duplicate_submit_is_conflict(self):
        self.f.pending()
        self.assertEqual((await self.f.request("POST", "/123/reviews/submit")).status_code, 409)
        self.f.mq.publish.assert_not_awaited()

    async def test_orphan_pending_row_prevents_second_submit(self):
        self.f.pending()
        self.f.doc.status = 0
        self.assertEqual((await self.f.request("PUT", "/123/publish")).status_code, 409)

    async def test_submit_missing_doc_does_not_read_mongo(self):
        self.f.doc = None
        self.assertEqual((await self.f.request("POST", "/123/reviews/submit")).status_code, 404)
        self.f.repository.get_by_content_id.assert_not_awaited()

    async def test_missing_body_does_not_create_review(self):
        self.f.body = None
        self.assertEqual((await self.f.request("PUT", "/123/publish")).status_code, 409)
        self.assertIsNone(self.f.review)
        self.assertEqual(self.f.doc.status, 0)

    async def test_blank_source_does_not_create_review(self):
        self.f.body["content"] = " \n"
        self.assertEqual((await self.f.request("PUT", "/123/publish")).status_code, 400)
        self.assertIsNone(self.f.review)

    async def test_corrupt_versions_and_relation_fail_before_mutation(self):
        for change in ({"version": True}, {"version": 0}, {"documentId": "999"}, {"content": 12}):
            f = ReviewFixture()
            f.body.update(change)
            self.assertEqual((await f.request("PUT", "/123/publish")).status_code, 500)
            self.assertIsNone(f.review)
            f.mq.publish.assert_not_awaited()

    async def test_unique_pending_violation_becomes_conflict_and_rolls_back(self):
        self.f.db.flush.side_effect = IntegrityError("insert", {}, SimpleNamespace(sqlstate="23505"))
        self.assertEqual((await self.f.request("PUT", "/123/publish")).status_code, 409)
        self.assertEqual(self.f.doc.status, 0)
        self.assertIsNone(self.f.review)

    async def test_approve_atomically_publishes_and_records_reviewer(self):
        f = self.f
        f.pending()
        response = await f.request("POST", "/reviews/tasks/321/approve",
                                   json={"reviewComment": "通过"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], 1)
        self.assertEqual(f.review.review_result, 1)
        self.assertEqual(f.review.reviewer_id, 999)
        self.assertEqual(f.mq.publish.await_count, 3)
        self.assertLess(f.events.index("doc-lock"), f.events.index("review-lock"))
        self.assertLess(f.events.index("commit"), f.events.index("mq-send"))

    async def test_approve_changed_version_keeps_both_pending(self):
        self.f.pending()
        self.f.body["version"] = 2
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/approve", json={})).status_code, 409)
        self.assertEqual(self.f.doc.status, 3)
        self.assertIsNone(self.f.review.review_result)
        self.f.mq.publish.assert_not_awaited()

    async def test_approve_missing_body_keeps_review_pending(self):
        self.f.pending()
        self.f.body = None
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/approve", json={})).status_code, 409)
        self.assertIsNone(self.f.review.review_result)

    async def test_approve_mongo_fault_is_503_with_no_decision(self):
        self.f.pending()
        self.f.repository.get_by_content_id.side_effect = ConnectionFailure("secret connection")
        response = await self.f.request("POST", "/reviews/tasks/321/approve", json={})
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("secret", response.text)
        self.assertIsNone(self.f.review.review_result)

    async def test_approve_pg_failure_rolls_back_both_and_never_sends(self):
        self.f.pending()
        self.f.db.flush.side_effect = RuntimeError("controlled SQL failure")
        with self.assertRaises(RuntimeError):
            await self.f.request("POST", "/reviews/tasks/321/approve", json={})
        self.assertEqual(self.f.doc.status, 3)
        self.assertIsNone(self.f.review.review_result)
        self.f.mq.publish.assert_not_awaited()

    async def test_approve_cancellation_rolls_back_and_propagates(self):
        self.f.pending()
        self.f.repository.get_by_content_id.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.f.request("POST", "/reviews/tasks/321/approve", json={})
        self.assertIsNone(self.f.review.review_result)
        self.assertEqual(self.f.doc.status, 3)

    async def test_approve_delivery_failure_keeps_committed_decision(self):
        self.f.pending()
        self.f.mq.publish.side_effect = RabbitMQError("RabbitMQ unavailable")
        with self.assertLogs(level="WARNING"):
            data = (await self.f.request("POST", "/reviews/tasks/321/approve", json={})).json()
        self.assertEqual(data["status"], 1)
        self.assertEqual(self.f.review.review_result, 1)
        self.assertEqual([data[n + "TaskStatus"] for n in ("index", "search", "kg")], ["unconfirmed"] * 3)

    async def test_repeated_approve_conflicts_without_second_delivery(self):
        self.f.pending()
        await self.f.request("POST", "/reviews/tasks/321/approve", json={})
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/approve", json={})).status_code, 409)
        self.assertEqual(self.f.mq.publish.await_count, 3)

    async def test_decision_on_wrong_document_state_is_conflict(self):
        self.f.pending()
        self.f.doc.status = 2
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/approve", json={})).status_code, 409)
        self.assertIsNone(self.f.review.review_result)

    async def test_reject_returns_draft_without_mongo_or_mq(self):
        self.f.pending()
        data = (await self.f.request("POST", "/reviews/tasks/321/reject", json={"reviewComment": " 补充来源 "})).json()
        self.assertEqual(data["status"], 0)
        self.assertEqual(self.f.review.review_result, 2)
        self.assertEqual(self.f.review.review_comment, "补充来源")
        self.f.repository.get_by_content_id.assert_not_awaited()
        self.f.mq.publish.assert_not_awaited()

    async def test_empty_rejection_is_schema_error(self):
        self.f.pending()
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/reject", json={})).status_code, 422)
        self.assertIsNone(self.f.review.review_result)

    async def test_deleted_pending_not_current_or_counted_but_history_retained(self):
        f = self.f
        f.pending()
        self.assertEqual((await f.request("DELETE", "/123")).status_code, 200)
        self.assertEqual((await f.request("GET", "/reviews/tasks/pending-count")).json(), 0)
        self.assertIsNone((await f.request("GET", "/123/reviews/current")).json())
        self.assertEqual(len((await f.request("GET", "/123/reviews/history")).json()), 1)
        self.assertEqual((await f.request("GET", "/reviews/tasks")).json()["total"], 0)
        self.assertIsNone(f.review.review_result)

    async def test_deleted_pending_approval_404_does_not_change_history(self):
        self.f.pending()
        self.f.doc.deleted = True
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/approve", json={})).status_code, 404)
        self.assertIsNone(self.f.review.review_result)
        self.f.repository.get_by_content_id.assert_not_awaited()

    async def test_workbench_bigints_pagination_and_processed_filters(self):
        self.f.pending()
        page = (await self.f.request("GET", "/reviews/tasks?pageSize=1")).json()
        self.assertEqual(page["items"][0]["id"], "321")
        self.assertEqual(page["items"][0]["documentId"], "123")
        await self.f.request("POST", "/reviews/tasks/321/reject", json={"reviewComment": "补充"})
        self.assertEqual((await self.f.request("GET", "/reviews/tasks?status=rejected")).json()["total"], 1)
        self.assertEqual((await self.f.request("GET", "/reviews/tasks?status=approved")).json()["total"], 0)

    async def test_bad_route_ids_and_query_do_not_enter_service(self):
        for path in ("/reviews/tasks/0/approve", "/reviews/tasks/invalid/approve", "/reviews/tasks/" + str(2**63) + "/approve"):
            self.assertEqual((await self.f.request("POST", path, json={})).status_code, 422)
        self.assertEqual((await self.f.request("GET", "/reviews/tasks?status=other")).status_code, 422)
        self.f.db.execute.assert_not_awaited()


class EditStateTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.f = ReviewFixture()

    async def test_published_content_fields_require_prior_downlisting(self):
        samples = {"content": "B", "title": "B", "summary": "B", "tags": "B", "category_id": "7",
                   "team_id": "7", "author_id": "7", "is_public": True}
        self.assertEqual(set(samples), REVIEW_PROTECTED_FIELDS)
        for name, value in samples.items():
            if name in {"is_public", "team_id"}:
                continue  # V15独立可见性更新由test_v15覆盖；混合内容请求仍拒绝。
            f = ReviewFixture()
            f.doc.status = 1
            self.assertEqual((await f.request("PATCH", "/123", json={name: value})).status_code,
                             422 if name == "author_id" else 400)
            f.repository.update.assert_not_awaited()
            self.assertEqual(f.doc.status, 1)
            f.mq.publish.assert_not_awaited()

    async def test_pending_protected_fields_cannot_change(self):
        for changes in ({"content": "B"}, {"title": "B"}, {"isPublic": True}, {"teamId": "7"}, {"summary": "B"}):
            f = ReviewFixture()
            f.pending()
            self.assertEqual((await f.request("PATCH", "/123", json=changes)).status_code, 400)
            f.repository.update.assert_not_awaited()

    async def test_pending_remark_cover_update_by_are_allowed(self):
        self.f.pending()
        response = await self.f.request("PATCH", "/123", json={"remark": "备注", "coverImage": "cover"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.f.doc.status, 3)
        self.assertEqual(self.f.body["version"], 1)
        self.f.mq.publish.assert_not_awaited()

    async def test_combined_downlisting_and_body_patch_cannot_bypass(self):
        self.f.doc.status = 1
        self.assertEqual((await self.f.request("PATCH", "/123", json={"status": 0, "content": "B"})).status_code, 400)
        self.assertEqual(self.f.doc.status, 1)
        self.f.repository.update.assert_not_awaited()

    async def test_save_draft_precedes_new_body_write(self):
        self.f.doc.status = 1
        self.assertEqual((await self.f.request("PUT", "/123/save-draft")).status_code, 200)
        self.assertEqual(self.f.doc.status, 0)
        self.assertEqual((await self.f.request("PATCH", "/123", json={"content": "B"})).status_code, 200)
        self.assertEqual(self.f.body["version"], 2)
        self.assertEqual(self.f.doc.status, 0)
        self.assertLess(self.f.events.index("commit"), self.f.events.index("mongo-write"))

    async def test_failed_draft_edit_never_restores_published(self):
        self.f.doc.status = 1
        await self.f.request("PUT", "/123/save-draft")
        self.f.repository.update.side_effect = ConnectionFailure("controlled mongo failure")
        with self.assertRaises(ConnectionFailure), self.assertLogs(level="ERROR"):
            await self.f.request("PATCH", "/123", json={"content": "B"})
        self.assertEqual(self.f.doc.status, 0)

    async def test_archive_preserves_source_and_only_published_is_allowed(self):
        self.f.doc.status = 1
        before = copy.deepcopy(self.f.body)
        self.assertEqual((await self.f.request("PUT", "/123/archive")).json()["status"], 2)
        self.assertEqual(self.f.body, before)
        self.assertEqual((await self.f.request("PUT", "/123/archive")).status_code, 400)
        self.assertEqual((await self.f.request("PUT", "/123/save-draft")).status_code, 400)

    async def test_archived_edit_then_publish_requires_review(self):
        self.f.doc.status = 2
        self.assertEqual((await self.f.request("PATCH", "/123", json={"content": "B"})).status_code, 200)
        self.assertEqual((await self.f.request("PUT", "/123/publish")).json()["status"], 3)
        self.f.mq.publish.assert_not_awaited()

    async def test_patch_cannot_set_published_or_pending_or_archive(self):
        for state in (1, 2, 3):
            f = ReviewFixture()
            self.assertEqual((await f.request("PATCH", "/123", json={"status": state})).status_code, 400)
            self.assertEqual(f.doc.status, 0)

    async def test_status_only_published_to_draft_compatibility_cleans(self):
        self.f.doc.status = 1
        self.assertEqual((await self.f.request("PATCH", "/123", json={"status": 0})).json()["status"], 0)
        self.assertEqual(self.f.mq.publish.await_count, 3)
        self.f.repository.update.assert_not_awaited()

    async def test_no_approval_published_content_patch_rebuilds_three_routes(self):
        self.f.approval = False
        self.f.doc.status = 1
        self.f.doc.publish_time = datetime(2026, 11, 18, 10)
        data = (await self.f.request("PATCH", "/123", json={"content": "B"})).json()
        self.assertEqual(data["status"], 1)
        self.assertEqual([data[n + "TaskStatus"] for n in ("index", "search", "kg")], ["queued"] * 3)
        self.assertEqual(self.f.body["version"], 2)

    async def test_no_approval_published_metadata_patch_rebuilds(self):
        self.f.approval = False
        self.f.doc.status = 1
        self.f.doc.publish_time = datetime(2026, 11, 18, 10)
        self.assertEqual((await self.f.request("PATCH", "/123", json={"tags": "new"})).status_code, 200)
        self.assertEqual(self.f.mq.publish.await_count, 3)
        self.assertEqual(self.f.body["version"], 1)

    async def test_no_approval_blank_patch_cannot_remain_published(self):
        self.f.approval = False
        self.f.doc.status = 1
        self.assertEqual((await self.f.request("PATCH", "/123", json={"content": " \n"})).status_code, 400)
        self.f.repository.update.assert_not_awaited()

    async def test_no_approval_pending_still_cannot_direct_publish(self):
        self.f.approval = False
        self.f.pending()
        self.assertEqual((await self.f.request("PUT", "/123/publish")).status_code, 400)
        self.assertIsNone(self.f.review.review_result)

    async def test_create_rejects_published_with_approval_and_other_states(self):
        for state in (1, 2, 3):
            self.assertEqual((await self.f.request("POST", "", json={"title": "A", "content": "B", "status": state})).status_code, 400)
        self.f.repository.create.assert_not_awaited()

    async def test_create_draft_has_no_task_and_create_no_approval_publishes(self):
        for approval, state in ((True, 0), (False, 1)):
            f = ReviewFixture()
            f.approval = approval
            f.doc = None
            with patch("app.services.document.next_snowflake_id_async", AsyncMock(return_value=123)):
                response = await f.request("POST", "", json={"title": "A", "content": "B", "status": state})
            self.assertEqual(response.status_code, 201)
            self.assertEqual(response.json()["status"], state)
            self.assertEqual(f.mq.publish.await_count, 0 if approval else 3)
            if not approval:
                self.assertIsNotNone(response.json()["publishTime"])


class PendingPipelineTests(unittest.IsolatedAsyncioTestCase):
    """新 PendingReview 状态复用 V5 的真实消费者/快照保护。"""

    async def test_pending_rag_task_does_not_read_source_or_call_model(self):
        from test_pipeline import OrchestratorTests
        from app.mq.messages import ReindexMessage
        fixture = OrchestratorTests()
        fixture.setUp()
        fixture.doc.status = DocumentStatus.PendingReview
        await fixture.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        fixture.repository.get_by_content_id.assert_not_awaited()
        fixture.embedding.embed_chunks.assert_not_awaited()
        fixture.index.replace_document_chunks.assert_not_awaited()
        fixture.index.delete_by_doc_id.assert_awaited_once_with("123")

    async def test_pending_kg_task_does_not_extract_or_build(self):
        from test_v5 import OrchestratorTests
        fixture = OrchestratorTests()
        fixture.setUp()
        fixture.fixture.doc.status = DocumentStatus.PendingReview
        incoming = await fixture.dispatch()
        incoming.ack.assert_awaited_once()
        fixture.model.extract.assert_not_awaited()
        fixture.graph.replace_document.assert_not_awaited()
        fixture.graph.delete_document.assert_awaited_once_with("123")

    async def test_pending_search_snapshot_is_removed(self):
        from test_v4 import PipelineTests
        fixture = PipelineTests()
        fixture.setUp()
        fixture.fixture.doc.status = DocumentStatus.PendingReview
        incoming = await fixture.dispatch()
        incoming.ack.assert_awaited_once()
        fixture.index.index_document.assert_not_awaited()
        fixture.index.delete_document.assert_awaited_once_with("123")

    async def test_entering_pending_during_embedding_refuses_old_write(self):
        from test_pipeline import OrchestratorTests
        from app.mq.messages import ReindexMessage
        fixture = OrchestratorTests()
        fixture.setUp()
        async def prepare(chunks):
            vectors = await fixture._embed(chunks)
            fixture.doc.status = DocumentStatus.PendingReview
            return vectors
        fixture.embedding.embed_chunks.side_effect = prepare
        await fixture.pipeline.handle_task(ReindexMessage(document_ids=["123"]))
        fixture.index.replace_document_chunks.assert_not_awaited()
        fixture.index.delete_by_doc_id.assert_awaited_once_with("123")

    async def test_entering_pending_during_extraction_refuses_old_graph(self):
        from test_v5 import OrchestratorTests, raw_data, normalize_extraction, LlmExtraction
        fixture = OrchestratorTests()
        fixture.setUp()
        async def extract(*args):
            fixture.fixture.doc.status = DocumentStatus.PendingReview
            return normalize_extraction(LlmExtraction.model_validate(raw_data()), 12, 15)
        fixture.model.extract.side_effect = extract
        incoming = await fixture.dispatch()
        incoming.ack.assert_awaited_once()
        fixture.graph.replace_document.assert_not_awaited()
        fixture.graph.delete_document.assert_awaited_once_with("123")


class ServiceBoundaryTests(unittest.IsolatedAsyncioTestCase):
    """服务被内部调用时也不能在缺依赖后先提交，或绕过驳回意见处理。"""

    async def test_missing_mq_free_edit_fails_before_mongo_write(self):
        from app.services.document import update_document
        from app.schemas.document import UpdateDocumentRequest
        f = ReviewFixture()
        f.doc.status = 1
        with self.assertLogs(level="ERROR"), self.assertRaises(RuntimeError):
            await update_document(f.db, f.repository, 123, UpdateDocumentRequest(content="B"), require_approval=False)
        self.assertEqual(f.doc.status, 1)
        f.repository.update.assert_not_awaited()

    async def test_missing_mq_downlisting_fails_before_state_commit(self):
        from app.services.document import update_document
        from app.schemas.document import UpdateDocumentRequest
        f = ReviewFixture()
        f.doc.status = 1
        with self.assertLogs(level="ERROR"), self.assertRaises(RuntimeError):
            await update_document(f.db, f.repository, 123, UpdateDocumentRequest(status=0), require_approval=True)
        self.assertEqual(f.doc.status, 1)
        self.assertNotIn("commit", f.events)

    async def test_reject_service_trims_base_request_comment(self):
        from app.services.document_review import decide_document_review
        from app.models.document_review import ReviewResult
        f = ReviewFixture()
        f.pending()
        await decide_document_review(f.db, f.repository, f.storage, f.mq, 321,
                                     ReviewDecisionRequest(review_comment="  补充来源  "), ReviewResult.Rejected)
        self.assertEqual(f.review.review_comment, "补充来源")


if __name__ == "__main__":
    unittest.main()
