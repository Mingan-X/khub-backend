"""V8边界测试：路由、契约、真实HMAC/SMTP协议封装，PG/Redis并发另做真实验收。"""

import asyncio
import json
import logging
import secrets
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.auth import get_current_user
from app.api.users import users, roles
from app.core.auth_resources import AuthAccessLogFilter
from app.core.challenges import ChallengeService, normalize_email
from app.core.config import Settings
from app.core.email import EmailService
from app.core.security import ADMIN, USER, REVIEWER, Principal
from app.models.auth import User, Role
from app.schemas.auth import RegisterRequest
from app.schemas.user import (CreateUserRequest, UpdateProfileRequest, UpdateUserRequest, AssignRolesRequest,
    ChangePasswordRequest, ResetPasswordEmailRequest, UpdateRoleRequest, CreateRoleRequest, QueryUserRequest)
from app.services.auth import AuthService
from app.services.email_auth import EmailAuthService
from app.services.user import assign_roles, preserve_last_admin, UserService


def user():
    return User(id=123, username="tester", password_hash="encoded", email="learner@example.com",
        pending_email="new@example.com", status=1, deleted=False, email_verified=1,
        credentials_version=1, email_version=2, real_name="Tester", avatar=None, last_login_at=None,
        created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc))


def database():
    db = MagicMock(spec=AsyncSession)
    db.__aenter__.return_value = db
    db.begin.return_value.__aexit__.return_value = False
    db.scalars.return_value = MagicMock()
    db.execute.return_value = MagicMock()
    return db


class SchemaTests(unittest.TestCase):
    def test_password_contract_and_secret_representation(self):
        password = secrets.token_urlsafe(18)
        data = ChangePasswordRequest(oldPassword="original", newPassword=password)
        self.assertNotIn(password, repr(data))
        for value in ("short", "x" * 129):
            with self.assertRaises(ValidationError):
                ChangePasswordRequest(oldPassword="original", newPassword=value)

    def test_status_strict_range_and_null(self):
        for value in (None, True, -1, 2, "1"):
            with self.assertRaises(ValidationError):
                UpdateUserRequest(status=value)
        self.assertEqual(UpdateUserRequest(status=0).status, 0)

    def test_roles_deduplicate_and_empty_replace(self):
        self.assertEqual(AssignRolesRequest(roleCodes=[USER, USER]).role_codes, [USER])
        self.assertEqual(AssignRolesRequest(roleCodes=[]).role_codes, [])
        with self.assertRaises(ValidationError):
            AssignRolesRequest(roleCodes=[" "])

    def test_profile_cannot_set_identity_role_or_activation(self):
        for values in ({"userId": "123"}, {"status": 1}, {"roleCodes": [ADMIN]}, {"emailVerified": 1}):
            with self.assertRaises(ValidationError):
                UpdateProfileRequest.model_validate(values)

    def test_six_ascii_digit_code(self):
        ResetPasswordEmailRequest(email="learner@example.com", code="000001", newPassword="valid password 123")
        for code in ("12345", "1234567", "１２３４５６", "abcdef"):
            with self.assertRaises(ValidationError):
                ResetPasswordEmailRequest(email="learner@example.com", code=code, newPassword="valid password 123")

    def test_roles_code_immutable_and_names_validated(self):
        with self.assertRaises(ValidationError):
            UpdateRoleRequest(roleCode=ADMIN)
        with self.assertRaises(ValidationError):
            CreateRoleRequest(roleCode="CUSTOM", roleName=" ")
        with self.assertRaises(ValidationError):
            UpdateRoleRequest(status=None)

    def test_query_preserves_zero_and_pagination_bounds(self):
        self.assertEqual(QueryUserRequest(status=0).status, 0)
        for values in ({"page": 0}, {"pageSize": 101}, {"status": 2}):
            with self.assertRaises(ValidationError):
                QueryUserRequest.model_validate(values)

    def test_smtp_tls_and_public_url_reject_unsafe_configs(self):
        for values in ({"smtp_use_tls": True, "smtp_start_tls": True}, {"smtp_host": "smtp.example.com"},
                       {"app_public_url": "http://example.com"}, {"app_public_url": "https://u:p@example.com"}):
            with self.assertRaises(ValidationError):
                Settings(**values)
        self.assertIsNone(Settings(smtp_username="").smtp_username)

    def test_access_log_redacts_credentials_only_in_path(self):
        token = secrets.token_urlsafe(32)
        record = logging.LogRecord("uvicorn.access", 20, "", 1, "%s - %s %s %s %s",
            ("client", "GET", "/auth/verify-email?token=" + token + "&other=ok", "1.1", 200), None)
        AuthAccessLogFilter().filter(record)
        self.assertNotIn(token, record.getMessage())
        self.assertIn("other=ok", record.getMessage())


class ChallengeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service = ChallengeService(Settings(), secrets.token_urlsafe(48))
        self.original_client = self.service.client
        self.service.client = SimpleNamespace(eval=AsyncMock(return_value=1), get=AsyncMock())

    async def asyncTearDown(self):
        await self.original_client.aclose()

    async def test_reset_code_and_email_not_stored_as_plaintext(self):
        issued = await self.service.issue_reset(user())
        arguments = self.service.client.eval.await_args.args
        record = json.loads(arguments[-3])
        self.assertEqual(len(issued.secret), 6)
        self.assertNotIn(issued.secret, record["code_hash"])
        self.assertNotIn(user().email, issued.key)
        self.assertEqual(record["user_id"], "123")
        self.assertEqual(record["credentials_version"], "1")
        self.assertEqual(record["email_version"], "2")

    async def test_activation_token_not_stored_and_uses_same_hash_slot(self):
        issued = await self.service.issue_activation(user(), "new@example.com", "email_change")
        arguments = self.service.client.eval.await_args.args
        record = json.loads(arguments[-3])
        self.assertNotIn(issued.secret, json.dumps(record))
        self.assertNotIn(issued.secret, issued.key)
        self.assertTrue(all(key.startswith(self.service.prefix) for key in (issued.key, *issued.companions)))

    async def test_hmac_purpose_and_email_normalization(self):
        self.assertEqual(self.service.reset_key("LEARNER@EXAMPLE.COM"), self.service.reset_key("learner@example.com"))
        self.assertNotEqual(self.service.digest("reset-code", "123456"), self.service.digest("other", "123456"))

    async def test_cooldown_and_old_versions_are_explicit_errors(self):
        for result, status in ((-1, 429), (-2, 409)):
            self.service.client.eval.return_value = result
            with self.assertRaises(HTTPException) as error:
                await self.service.issue_reset(user())
            self.assertEqual(error.exception.status_code, status)

    async def test_redis_fault_is_sanitized_and_not_retried(self):
        self.service.client.eval.side_effect = RuntimeError("sensitive connection detail")
        with self.assertRaises(HTTPException) as error:
            await self.service.issue_reset(user())
        self.assertEqual(error.exception.status_code, 503)
        self.assertNotIn("sensitive", error.exception.detail)
        self.service.client.eval.assert_awaited_once()

    async def test_missing_code_never_claims_success(self):
        self.service.client.eval.return_value = None
        with self.assertRaises(HTTPException) as error:
            await self.service.consume_reset("learner@example.com", "123456")
        self.assertEqual(error.exception.status_code, 400)

    async def test_corrupted_activation_record_is_sanitized(self):
        self.service.client.get.return_value = "{bad-json"
        with self.assertRaises(HTTPException) as error:
            await self.service.consume_activation("token")
        self.assertEqual(error.exception.status_code, 503)

    async def test_discard_carries_exact_nonce(self):
        issued = await self.service.issue_reset(user())
        await self.service.discard(issued)
        self.assertEqual(self.service.client.eval.await_args.args[-1], issued.nonce)


class FlowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = database()
        self.user = user()
        self.db.scalars.return_value.one_or_none.return_value = self.user
        self.db.get.return_value = self.user
        self.passwords = SimpleNamespace(hash=AsyncMock(return_value="new encoded"), verify=AsyncMock(return_value=(True, None)))
        self.challenges = SimpleNamespace(consume_activation=AsyncMock(), consume_reset=AsyncMock(),
            discard=AsyncMock(), issue_activation=AsyncMock(), issue_reset=AsyncMock(), reserve_generic=AsyncMock())
        self.flow = EmailAuthService(lambda: self.db, self.passwords, self.challenges, SimpleNamespace(), Settings())
        self.data = {"user_id": "123", "email": self.user.email, "purpose": "reset", "credentials_version": "1", "email_version": "2"}

    async def test_activation_does_not_override_disabled_status(self):
        self.user.status, self.user.email_verified = 0, 0
        self.challenges.consume_activation.return_value = {**self.data, "purpose": "register"}
        await self.flow.verify("token")
        self.assertEqual(self.user.status, 0)
        self.assertEqual(self.user.email_verified, 1)

    async def test_old_versions_do_not_change_account(self):
        self.challenges.consume_activation.return_value = {**self.data, "purpose": "register", "credentials_version": "0"}
        with self.assertRaises(HTTPException):
            await self.flow.verify("token")
        self.assertEqual(self.user.email_version, 2)

    async def test_email_change_switches_pending_and_revokes_in_transaction(self):
        self.challenges.consume_activation.return_value = {**self.data, "purpose": "email_change", "email": self.user.pending_email}
        await self.flow.verify("token")
        self.assertEqual(self.user.email, "new@example.com")
        self.assertIsNone(self.user.pending_email)
        self.assertEqual(self.user.credentials_version, 2)
        self.db.execute.assert_awaited_once()

    async def test_wrong_code_does_not_run_expensive_hash(self):
        self.challenges.consume_reset.side_effect = HTTPException(400, "wrong code")
        with self.assertRaises(HTTPException):
            await self.flow.reset("learner@example.com", "000000", "valid password 123")
        self.passwords.hash.assert_not_awaited()
        self.db.begin.assert_not_called()

    async def test_reset_binds_versions_and_updates_password_with_revocation(self):
        self.challenges.consume_reset.return_value = self.data
        await self.flow.reset("LEARNER@EXAMPLE.COM", "000000", "valid password 123")
        self.assertEqual(self.user.password_hash, "new encoded")
        self.assertEqual(self.user.credentials_version, 2)
        self.db.execute.assert_awaited_once()

    async def test_consumed_code_pg_failure_is_not_restored_or_successful(self):
        self.challenges.consume_reset.return_value = self.data
        self.db.begin.return_value.__aexit__.side_effect = RuntimeError("commit failure")
        with self.assertRaises(RuntimeError):
            await self.flow.reset(self.user.email, "000000", "valid password 123")
        self.challenges.discard.assert_not_awaited()

    async def test_smtp_failure_and_cancel_attempt_nonce_cleanup(self):
        for exception in (HTTPException(503, "SMTP unavailable"), asyncio.CancelledError()):
            callback = AsyncMock(side_effect=exception)
            with self.assertRaises(type(exception)):
                await self.flow.deliver(SimpleNamespace(nonce="exact"), callback)
        self.assertEqual(self.challenges.discard.await_count, 2)

    async def test_cleanup_failure_preserves_original_send_error(self):
        self.challenges.discard.side_effect = RuntimeError("redis unavailable")
        with self.assertRaises(HTTPException) as error:
            await self.flow.deliver(object(), AsyncMock(side_effect=HTTPException(503, "SMTP unavailable")))
        self.assertEqual(error.exception.detail, "SMTP unavailable")

    async def test_assign_validates_before_deleting_roles(self):
        self.db.scalars.return_value.all.return_value = []
        with self.assertRaises(HTTPException):
            await assign_roles(self.db, 123, [USER])
        self.db.execute.assert_not_awaited()

    async def test_last_enabled_admin_cannot_be_removed(self):
        self.db.get.return_value = object()
        self.db.execute.return_value.scalar_one.return_value = 1
        with self.assertRaises(HTTPException) as error:
            await preserve_last_admin(self.db, self.user, Role(id=1), roles=[])
        self.assertEqual(error.exception.status_code, 409)

    async def test_profile_email_requires_password_and_preserves_old_before_verification(self):
        service = UserService(lambda: self.db, self.passwords, self.flow)
        actor = Principal(123, "tester", None, (USER,), "sid")
        with self.assertRaises(HTTPException) as error:
            await service.update(actor, 123, UpdateProfileRequest(email="new@example.com"), personal=True)
        self.assertEqual(error.exception.status_code, 422)
        self.db.begin.assert_not_called()

    async def test_disabled_user_cannot_complete_personal_password_change(self):
        self.user.status = 0
        service = UserService(lambda: self.db, self.passwords, self.flow)
        actor = Principal(123, "tester", None, (USER,), "sid")
        with self.assertRaises(HTTPException) as error:
            await service.password(actor, 123, "new password 123", "old", personal=True)
        self.assertEqual(error.exception.status_code, 401)
        self.db.execute.assert_not_awaited()

    async def test_page_assembles_multiple_roles_without_duplicate_users(self):
        self.db.scalars.return_value.all.return_value = [self.user]
        count_result = MagicMock()
        count_result.scalar_one.return_value = 1
        assignments = MagicMock()
        assignments.all.return_value = [(123, USER), (123, REVIEWER)]
        self.db.execute.side_effect = [count_result, assignments]
        response = await UserService(lambda: self.db, self.passwords, self.flow).page(QueryUserRequest(pageSize=1))
        self.assertEqual(response.total, 1)
        self.assertEqual(len(response.items), 1)
        self.assertEqual(set(response.items[0].role_codes), {USER, REVIEWER})

    async def test_enabled_email_verification_requires_email_before_hash(self):
        service = AuthService(lambda: self.db, None, self.passwords, require_email_verification=True)
        with self.assertRaises(HTTPException) as error:
            await service.register(RegisterRequest(username="tester", password="valid password 123"))
        self.assertEqual(error.exception.status_code, 422)
        self.passwords.hash.assert_not_awaited()

    async def test_fresh_initializer_refuses_existing_database(self):
        from app.scripts import create_tables
        connection = SimpleNamespace(run_sync=AsyncMock(return_value=["kh_document"]), execute=AsyncMock())
        engine = MagicMock()
        engine.begin.return_value.__aenter__.return_value = connection
        engine.dispose = AsyncMock()
        with patch.object(create_tables, "engine", engine):
            with self.assertRaises(RuntimeError):
                await create_tables.main()
        connection.execute.assert_not_awaited()
        self.assertEqual(connection.run_sync.await_count, 1)


class MailTests(unittest.IsolatedAsyncioTestCase):
    async def test_message_validity_matches_custom_configuration(self):
        service = EmailService(Settings(activation_ttl_seconds=3600, reset_code_ttl_seconds=120))
        with patch("app.core.email.aiosmtplib.send", new=AsyncMock(return_value=({}, "OK"))) as send:
            await service.activation("learner@example.com", "tester", "token")
            self.assertIn("1小时", send.await_args.args[0].get_content())
            await service.reset_code("learner@example.com", "tester", "123456")
            self.assertIn("2分钟", send.await_args.args[0].get_content())

    async def test_plain_message_and_transport_options(self):
        service = EmailService(Settings())
        with patch("app.core.email.aiosmtplib.send", new=AsyncMock(return_value=({}, "OK"))) as send:
            await service.activation("learner@example.com", "<name>", "private-token")
        message = send.await_args.args[0]
        self.assertEqual(message.get_content_type(), "text/plain")
        self.assertIn("/auth/verify-email?token=private-token", message.get_content())
        self.assertFalse(send.await_args.kwargs["use_tls"])
        self.assertFalse(send.await_args.kwargs["start_tls"])

    async def test_refused_recipient_never_reports_success(self):
        with patch("app.core.email.aiosmtplib.send", new=AsyncMock(return_value=({"recipient": "refused"}, "no"))):
            with self.assertRaises(HTTPException) as error:
                await EmailService(Settings()).reset_code("learner@example.com", "tester", "123456")
        self.assertEqual(error.exception.status_code, 503)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.app = FastAPI()
        self.app.include_router(users)
        self.app.include_router(roles)
        self.actor = Principal(123, "tester", None, (USER,), "sid")
        self.app.dependency_overrides[get_current_user] = lambda: self.actor
        self.app.state.user_service = SimpleNamespace(get=AsyncMock(), create=AsyncMock(), update=AsyncMock(),
            statistics=AsyncMock(return_value={"documentCount": 0}), password=AsyncMock(return_value={"message": "ok"}))
        self.app.state.role_service = SimpleNamespace()

    async def request(self, method, path, **kwargs):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://test") as client:
            return await client.request(method, path, **kwargs)

    async def test_user_cannot_call_admin_users_or_roles(self):
        for method, path, kwargs in (("GET", "/users/page", {}), ("GET", "/users/123", {}),
            ("PUT", "/users/123", {"json": {}}), ("DELETE", "/users/123", {}),
            ("PUT", "/users/123/roles", {"json": {"roleCodes": [ADMIN]}}),
            ("GET", "/roles/list", {}), ("POST", "/roles", {"json": {"roleName": "Test", "roleCode": "TEST"}})):
            self.assertEqual((await self.request(method, path, **kwargs)).status_code, 403)

    async def test_self_statistics_and_password_use_principal_id(self):
        self.assertEqual((await self.request("GET", "/users/me/stats")).status_code, 200)
        self.app.state.user_service.statistics.assert_awaited_once_with(123)
        self.assertEqual((await self.request("PUT", "/users/password/change", json={"oldPassword": "old", "newPassword": "valid password 123"})).status_code, 200)
        self.assertEqual(self.app.state.user_service.password.await_args.args[1], 123)

    async def test_profile_spoof_and_bad_id_are_422(self):
        self.assertEqual((await self.request("PUT", "/users/me", json={"status": 1})).status_code, 422)
        self.actor = Principal(123, "tester", None, (ADMIN,), "sid")
        self.assertEqual((await self.request("GET", "/users/0")).status_code, 422)
