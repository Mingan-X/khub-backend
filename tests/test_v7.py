"""V7 真签名/真哈希及真实路由的安全边界；PG并发另做隔离真实验收。"""

import asyncio
import copy
import secrets
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import jwt
from fastapi import Depends, FastAPI, HTTPException
from pydantic import SecretStr, ValidationError
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.auth import default_auth_guard, get_auth_service, get_current_user, public, router as auth_router
from app.api.documents import router as document_router
from app.core.config import Settings
from app.core.security import ADMIN, REVIEWER, USER, PasswordService, Principal, TokenCodec, utc_now
from app.models.auth import AuthSession, Role, User
from app.models.document import Document
from app.schemas.auth import RegisterRequest
from app.schemas.document import QueryDocumentRequest, UpdateDocumentRequest
from app.services.auth import AuthService
from app.services.document import get_document_detail, list_document_metadata, soft_delete_document, update_document
from app.services.document_access import assert_readable, assert_writable
from test_v6 import ReviewFixture


def actor(user_id=999, roles=(USER,)):
    # 本组仍测试V7对象规则；角色持有V10默认接口码，避免先被功能门禁挡住。
    codes = ("document:list", "document:create", "document:edit", "document:delete", "search") if USER in roles else (
        "document:list", "document:review", "search") if REVIEWER in roles else ()
    return Principal(user_id, "tester", "Tester", roles, str(uuid4()), permissions=codes)


class TokenTests(unittest.TestCase):
    def setUp(self):
        self.config = Settings(jwt_secret=SecretStr(secrets.token_urlsafe(48)))
        self.codec = TokenCodec(self.config)
        now = utc_now()
        self.claims = {"sub": "123", "username": "tester", "sid": str(uuid4()), "jti": str(uuid4()),
                       "type": "access", "iat": int(now.timestamp()), "exp": int((now + timedelta(minutes=5)).timestamp()),
                       "iss": self.codec.issuer, "aud": self.codec.audience}

    def encode(self, claims=None, **kwargs):
        return jwt.encode(claims or self.claims, self.codec.secret, algorithm=kwargs.get("algorithm", "HS256"))

    def denied(self, token, kind="access"):
        with self.assertRaises(HTTPException) as error:
            self.codec.decode(token, kind)
        self.assertEqual(error.exception.status_code, 401)
        self.assertNotIn(token, error.exception.detail)

    def test_real_signature_roundtrip(self):
        self.assertEqual(self.codec.decode(self.encode(), "access"), self.claims)

    def test_wrong_key(self):
        self.denied(jwt.encode(self.claims, secrets.token_urlsafe(48), algorithm="HS256"))

    def test_algorithm_is_fixed(self):
        self.denied(self.encode(algorithm="HS384"))

    def test_unsigned_is_rejected(self):
        self.denied(jwt.encode(self.claims, None, algorithm="none"))

    def test_all_required_claims(self):
        for key in ("sub", "sid", "jti", "type", "iat", "exp", "iss", "aud"):
            with self.subTest(key=key):
                claims = dict(self.claims)
                del claims[key]
                self.denied(self.encode(claims))

    def test_issuer_and_audience(self):
        for key, value in (("iss", "other"), ("aud", "other"), ("aud", [self.codec.audience])):
            with self.subTest(key=key, value=value):
                self.denied(self.encode({**self.claims, key: value}))

    def test_expired_and_future_iat(self):
        self.denied(self.encode({**self.claims, "exp": self.claims["iat"] - 1}))
        self.denied(self.encode({**self.claims, "iat": self.claims["iat"] + 100}))

    def test_purpose_separation(self):
        self.denied(self.encode(), "refresh")
        self.denied(self.encode({**self.claims, "type": "refresh"}))

    def test_claim_types_ranges_and_uuid(self):
        for key, value in (("sub", "0"), ("sub", "-1"), ("sub", str(2**63)), ("sub", 123),
                           ("sub", "１２３"), ("exp", True), ("iat", False), ("sid", "bad"), ("jti", None)):
            with self.subTest(key=key, value=value):
                self.denied(self.encode({**self.claims, key: value}))

    def test_weak_or_missing_configuration_refuses_codec(self):
        for secret in (None, "dev-secret-change-me", "a" * 48):
            with self.assertRaises(RuntimeError):
                TokenCodec(self.config.model_copy(update={"jwt_secret": SecretStr(secret) if secret else None}))

    def test_absolute_session_expiry_limits_access(self):
        now = utc_now()
        user = User(id=123, username="tester", password_hash="unused")
        session = AuthSession(id=str(uuid4()), user_id=123, refresh_jti=str(uuid4()), created_at=now,
                              expires_at=now + timedelta(seconds=100))
        service = AuthService(None, self.codec, None)
        result = service.tokens(user, (USER,), session)
        access = self.codec.decode(result.access_token, "access")
        refresh = self.codec.decode(result.refresh_token, "refresh")
        self.assertEqual(access["exp"], refresh["exp"])
        self.assertLessEqual(result.expires_in, 100)
        self.assertEqual(result.user_info.model_dump(by_alias=True)["roles"], [USER])


class PasswordTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service = PasswordService(1)
        await self.service.prepare()

    async def test_real_argon2_salted_and_verifiable(self):
        password = secrets.token_urlsafe(18)
        first, second = await self.service.hash(password), await self.service.hash(password)
        self.assertTrue(first.startswith("$argon2id$"))
        self.assertNotEqual(first, second)
        self.assertEqual(await self.service.verify(password, first), (True, None))
        self.assertFalse((await self.service.verify("incorrect", first))[0])

    async def test_spaces_preserved_and_missing_user_never_valid(self):
        encoded = await self.service.hash(" long password with spaces ")
        self.assertTrue((await self.service.verify(" long password with spaces ", encoded))[0])
        self.assertFalse((await self.service.verify("long password with spaces", encoded))[0])
        self.assertFalse((await self.service.verify("wrong", None))[0])

    async def test_corrupted_hash_is_sanitized(self):
        with self.assertRaises(HTTPException) as error:
            await self.service.verify("any", "invalid-sensitive-hash")
        self.assertEqual(error.exception.status_code, 503)
        self.assertNotIn("invalid-sensitive-hash", error.exception.detail)

    async def test_password_limits_and_no_role_injection(self):
        for changes in ({"password": "short"}, {"password": "x" * 129}, {"roles": [ADMIN]}, {"username": " name "}):
            with self.assertRaises(ValidationError):
                RegisterRequest.model_validate({"username": "tester", "password": "valid password 123", **changes})

    async def test_email_uses_pydantic_mature_validator_without_deliverability_lookup(self):
        valid = RegisterRequest(username="tester", password="valid password 123", email="learner@example.com")
        self.assertEqual(valid.email, "learner@example.com")
        for value in ("invalid", "a@@example.com", "a b@example.com"):
            with self.assertRaises(ValidationError):
                RegisterRequest(username="tester", password="valid password 123", email=value)

    async def test_native_task_cancel_does_not_release_running_hash_slot(self):
        import threading
        import time
        from unittest.mock import patch
        started, release = threading.Event(), threading.Event()
        active, maximum = 0, 0
        def slow_hash(value):
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            started.set()
            release.wait(2)
            active -= 1
            return "encoded"
        with patch.object(self.service.hasher, "hash", slow_hash):
            first = asyncio.create_task(self.service.hash("first"))
            while not started.is_set():
                await asyncio.sleep(0.001)
            first.cancel()
            second = asyncio.create_task(self.service.hash("second"))
            await asyncio.sleep(0.03)
            self.assertFalse(first.done())
            self.assertEqual(maximum, 1)
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await first
            self.assertEqual(await second, "encoded")
            self.assertEqual(maximum, 1)


class PermissionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.f = ReviewFixture()
        self.f.actor = actor()
        self.f.doc.author_id = 1234

    async def test_missing_bearer_is_401(self):
        self.f.app.dependency_overrides.pop(get_current_user)
        self.f.app.dependency_overrides[get_auth_service] = lambda: SimpleNamespace(current=AsyncMock())
        response = await self.f.request("GET", "/123")
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.headers["WWW-Authenticate"], "Bearer")
        self.f.repository.get_by_content_id.assert_not_awaited()

    async def test_user_cannot_open_reviewer_routes(self):
        for method, path, values in (("GET", "/reviews/tasks", {}), ("GET", "/reviews/tasks/pending-count", {}),
                                     ("POST", "/reviews/tasks/321/approve", {"json": {}}),
                                     ("POST", "/reviews/tasks/321/reject", {"json": {"reviewComment": "拒绝"}})):
            response = await self.f.request(method, path, **values)
            self.assertEqual(response.status_code, 403)
        self.f.db.scalars.assert_not_awaited()

    async def test_other_private_document_not_read_before_mongo(self):
        self.f.db.get.return_value = self.f.doc
        response = await self.f.request("GET", "/123")
        self.assertEqual(response.status_code, 403)
        self.f.repository.get_by_content_id.assert_not_awaited()

    async def test_other_history_also_requires_permission(self):
        for path in ("/123/reviews/current", "/123/reviews/history"):
            self.assertEqual((await self.f.request("GET", path)).status_code, 403)

    async def test_published_public_is_readable_but_not_writable(self):
        from datetime import datetime
        self.f.doc.status, self.f.doc.is_public = 1, True
        self.f.doc.publish_time = datetime(2026, 11, 18, 12)
        self.assertEqual((await self.f.request("GET", "/123")).status_code, 200)
        self.assertEqual((await self.f.request("PATCH", "/123", json={"remark": "edit"})).status_code, 403)

    async def test_all_write_routes_check_owner_inside_lock(self):
        self.f.doc.status = 1
        for method, path, values in (("PATCH", "/123", {"json": {"remark": "edit"}}), ("PUT", "/123/publish", {}),
                                    ("PUT", "/123/save-draft", {}), ("PUT", "/123/archive", {}),
                                    ("POST", "/123/reviews/submit", {}), ("DELETE", "/123", {})):
            self.f.events.clear()
            self.assertEqual((await self.f.request(method, path, **values)).status_code, 403)
            self.assertIn("doc-lock", self.f.events)
            self.assertIn("rollback", self.f.events)
        self.f.repository.update.assert_not_awaited()
        self.f.repository.soft_delete.assert_not_awaited()
        self.f.mq.publish.assert_not_awaited()

    async def test_reviewer_can_read_and_approve_but_not_edit(self):
        self.f.actor = actor(999, (REVIEWER,))
        self.assertEqual((await self.f.request("GET", "/123")).status_code, 200)
        self.assertEqual((await self.f.request("PATCH", "/123", json={"remark": "edit"})).status_code, 403)
        self.f.pending()
        self.assertEqual((await self.f.request("POST", "/reviews/tasks/321/approve", json={})).status_code, 200)
        self.assertEqual(self.f.review.reviewer_id, 999)
        self.assertEqual(self.f.review.reviewer_name, "Tester")

    async def test_forged_identity_rejected_for_admin_too(self):
        self.f.actor = actor(999, (ADMIN,))
        for method, path, data in (("POST", "", {"title": "test", "content": "body", "authorId": "7"}),
                                   ("POST", "", {"title": "test", "content": "body", "createBy": None}),
                                   ("PATCH", "/123", {"updateBy": "7"}), ("PATCH", "/123", {"author_id": None}),
                                   ("POST", "/reviews/tasks/321/approve", {"reviewerId": "7"}),
                                   ("POST", "/reviews/tasks/321/reject", {"reviewComment": "拒绝", "reviewerName": "fake"})):
            self.assertEqual((await self.f.request(method, path, json=data)).status_code, 422)
        self.f.repository.create.assert_not_awaited()
        self.f.mq.publish.assert_not_awaited()

    async def test_create_stamps_owner_and_updates_stamps_actor(self):
        self.f.actor = actor(999, (USER,))
        response = await self.f.request("POST", "", json={"title": "test", "content": "body"})
        self.assertEqual(response.status_code, 201)
        for field in ("authorId", "createBy", "updateBy"):
            self.assertEqual(response.json()[field], "999")
        self.assertEqual((await self.f.request("PATCH", "/123", json={"remark": "edited"})).status_code, 200)
        self.assertEqual(self.f.doc.update_by, 999)

    async def test_visible_scope_applied_to_count_and_pagination(self):
        db = MagicMock(spec=AsyncSession)
        db.execute.return_value = MagicMock()
        db.execute.return_value.scalar_one.return_value = 0
        db.execute.return_value.all.return_value = [(None, 0)]
        db.scalars.return_value = MagicMock()
        db.scalars.return_value.all.return_value = []
        await list_document_metadata(db, QueryDocumentRequest(page=2, page_size=5), actor=actor())
        self.assertEqual(db.execute.await_count, 1)
        sql = str(db.execute.await_args.args[0].compile(dialect=postgresql.dialect()))
        self.assertIn("visible_total", sql)
        self.assertIn("visible_documents", sql)
        self.assertIn("author_id", sql)
        self.assertIn("is_public IS true", sql)
        self.assertIn("OFFSET", sql)

    async def test_deleted_public_not_readable(self):
        doc = Document(author_id=1234, status=1, is_public=True, deleted=True)
        with self.assertRaises(HTTPException):
            assert_readable(doc, actor())
        assert_readable(doc, actor(1234))


class DefaultProtectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_public_request_schemas_exclude_server_identity_fields(self):
        from app.schemas.document_body import CreateDocumentBody, UpdateDocumentBody, UploadDocumentBody, ReviewDecisionBody, RejectReviewBody
        for model in (CreateDocumentBody, UpdateDocumentBody, UploadDocumentBody, ReviewDecisionBody, RejectReviewBody):
            properties = model.model_json_schema()["properties"]
            self.assertFalse(set(properties).intersection({"authorId", "createBy", "updateBy", "reviewerId", "reviewerName"}))

    async def test_application_default_guards_and_validation_secret_redaction(self):
        from app.main import app
        previous = getattr(app.state, "auth_service", None)
        app.state.auth_service = SimpleNamespace(current=AsyncMock(return_value=actor()))
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                self.assertEqual((await client.get("/health")).status_code, 200)
                for path in ("/health/db", "/health/mongo", "/health/es", "/health/mq", "/health/pipeline", "/health/neo4j", "/auth/me", "/documents"):
                    self.assertEqual((await client.get(path)).status_code, 401)
                password = secrets.token_urlsafe(6)
                response = await client.post("/auth/register", json={"username": "tester", "password": password})
                self.assertEqual(response.status_code, 422)
                self.assertNotIn(password, response.text)
                self.assertTrue(all("input" not in row and "ctx" not in row for row in response.json()["detail"]))
        finally:
            if previous is None:
                del app.state.auth_service
            else:
                app.state.auth_service = previous

    async def test_new_endpoint_defaults_to_protected_and_public_is_explicit(self):
        service = SimpleNamespace(current=AsyncMock(return_value=actor()))
        app = FastAPI(dependencies=[Depends(default_auth_guard)])
        app.state.auth_service = service

        @app.get("/public")
        @public
        async def open_endpoint():
            return {"ok": True}

        @app.get("/new")
        async def new_endpoint():
            return {"ok": True}

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            self.assertEqual((await client.get("/public")).status_code, 200)
            self.assertEqual((await client.get("/new")).status_code, 401)
            self.assertEqual((await client.get("/new", headers={"Authorization": "Bearer signed-token"})).status_code, 200)

    async def test_register_transaction_does_not_return_success_after_commit_failure(self):
        db = MagicMock(spec=AsyncSession)
        db.__aenter__.return_value = db
        db.begin.return_value.__aexit__.side_effect = SQLAlchemyError("commit failed")
        db.scalars.return_value = MagicMock()
        db.scalars.return_value.one_or_none.return_value = Role(id=1, code=USER, status=1)
        service = AuthService(lambda: db, None, SimpleNamespace(hash=AsyncMock(return_value="hashed")))
        with self.assertRaises(SQLAlchemyError):
            await service.register(RegisterRequest(username="tester", password="valid password 123"))
        self.assertEqual(db.add.call_count, 2)

    async def test_disabled_default_role_stops_registration(self):
        db = MagicMock(spec=AsyncSession)
        db.__aenter__.return_value = db
        db.scalars.return_value = MagicMock()
        db.scalars.return_value.one_or_none.return_value = None
        service = AuthService(lambda: db, None, SimpleNamespace(hash=AsyncMock(return_value="hashed")))
        with self.assertRaises(HTTPException) as error:
            await service.register(RegisterRequest(username="tester", password="valid password 123"))
        self.assertEqual(error.exception.status_code, 503)
        db.add.assert_not_called()
