"""会话契约、生成前拒绝、失败/取消不保存；实际PG并发/回滚另验收。"""

import asyncio
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from fastapi import FastAPI, HTTPException
from pydantic import ValidationError
import httpx
from app.api.ai import router
from app.api.auth import get_current_user
from app.core.security import Principal, USER
from app.schemas.ai import ChatRequest, ChatResponse, ChatSource
from app.schemas.chat_session import SessionCreate, SessionRename, SessionQuery, SessionResponse
from app.services.chat_session import SessionChatService, title_from_question, capacity, owned, current_actor_in_transaction
from app.models.chat import AiSession, AiMessage
from app.services.ai_chat import messages
from test_v11 import fixture


def actor():
    return Principal(123, "test", None, (USER,), "sid", permissions=("search",))


class Contracts(unittest.TestCase):
    def test_session_id_strict_bigint(self):
        self.assertEqual(ChatRequest(content="q", sessionId="123").session_id, "123")
        for value in ("0","01","-1",str(2**63),"１２３",True,123):
            with self.assertRaises(ValidationError):ChatRequest(content="q", sessionId=value)

    def test_title_default_trim_and_blank_rename(self):
        self.assertIsNone(SessionCreate(title=" ").title)
        self.assertEqual(SessionRename(title="  Name  ").title,"Name")
        for value in (" ","x"*81,"a\nb","\x00"):
            with self.assertRaises(ValidationError):SessionRename(title=value)

    def test_query_limits_and_no_identity(self):
        SessionQuery(page=1,pageSize=100)
        for values in ({"page":0},{"pageSize":101},{"userId":"999"}):
            with self.assertRaises(ValidationError):SessionQuery(**values)
        with self.assertRaises(ValidationError):SessionCreate(userId="999")
        with self.assertRaises(ValidationError):ChatRequest(content="q",sources=[])

    def test_snapshot_serialization_id_and_utc(self):
        now=datetime.now(timezone.utc)
        dto=SessionResponse.model_validate(AiSession(id=4000000000000000001,user_id=123,title="T",turn_count=0,created_at=now,updated_at=now))
        value=dto.model_dump(mode="json",by_alias=True)
        self.assertEqual(value["id"],"4000000000000000001")
        self.assertNotIn("userId",value)

    def test_title_summary_unicode_and_capacity(self):
        self.assertEqual(title_from_question(" a\n b "), "a b")
        self.assertEqual(title_from_question("😀"*31), "😀"*30+"…")
        capacity(SimpleNamespace(turn_count=199))
        with self.assertRaises(HTTPException) as caught:capacity(SimpleNamespace(turn_count=200))
        self.assertEqual(caught.exception.status_code,409)

    def test_database_declares_cascade_and_turn_uniqueness(self):
        foreign=next(iter(AiMessage.__table__.foreign_keys))
        self.assertEqual(foreign.ondelete,"CASCADE")
        self.assertIn("uq_ai_message_turn_role",{c.name for c in AiMessage.__table__.constraints})
        self.assertEqual(next(iter(AiSession.__table__.foreign_keys)).target_fullname,"kh_user.id")
        self.assertTrue(AiMessage.__table__.c.sources.type.none_as_null)

    def test_model_context_remains_current_question_only(self):
        result=messages("this question",[fixture()[3]])
        self.assertEqual(len(result),3)
        self.assertIn("this question",result[-1].content)
        self.assertNotIn("sessionId",str(result))


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.sessions=SimpleNamespace(preflight=AsyncMock(),append_turn=AsyncMock(
            return_value=ChatResponse(answer="saved",sources=[],session_id="123")))
        self.metadata=SimpleNamespace(hits=[])
        self.rag=SimpleNamespace(run=AsyncMock(return_value=(ChatResponse(answer="no results",sources=[]),self.metadata)),
            retrieval=SimpleNamespace(access=SimpleNamespace(revalidate=AsyncMock())))
        self.service=SessionChatService(self.sessions,self.rag)
        self.payload=ChatRequest(content="question",sessionId="123")
        self.authenticate=AsyncMock(return_value=actor())

    async def test_foreign_session_fails_before_retrieval(self):
        self.sessions.preflight.side_effect=HTTPException(404,"not found")
        with self.assertRaises(HTTPException):await self.service.run(self.payload,actor(),self.authenticate)
        self.rag.run.assert_not_awaited();self.sessions.append_turn.assert_not_awaited()

    async def test_empty_result_is_saved_only_after_revalidation(self):
        events=[]
        self.sessions.preflight.side_effect=lambda *args:events.append("preflight")
        self.rag.retrieval.access.revalidate.side_effect=lambda *args:events.append("verify")
        async def save(*args):events.append("save");return ChatResponse(answer="none",sources=[],session_id="123")
        self.sessions.append_turn.side_effect=save
        result,_=await self.service.run(self.payload,actor(),self.authenticate)
        self.assertEqual(events,["preflight","verify","save"]);self.assertEqual(result.session_id,"123")

    async def test_model_error_cancellation_and_invalid_citation_save_nothing(self):
        for error in (HTTPException(502,"invalid citation"),HTTPException(503,"model error"),asyncio.CancelledError()):
            self.rag.run.side_effect=error
            with self.assertRaises(type(error)):await self.service.run(self.payload,actor(),self.authenticate)
        self.sessions.append_turn.assert_not_awaited()

    async def test_revocation_before_commit_drops_result(self):
        self.rag.retrieval.access.revalidate.side_effect=HTTPException(401,"revoked")
        with self.assertRaises(HTTPException):await self.service.run(self.payload,actor(),self.authenticate)
        self.sessions.append_turn.assert_not_awaited()

    async def test_deleted_session_not_recreated_by_wrapper(self):
        self.sessions.append_turn.side_effect=HTTPException(404,"deleted")
        with self.assertRaises(HTTPException) as error:await self.service.run(self.payload,actor(),self.authenticate)
        self.assertEqual(error.exception.status_code,404)
        self.sessions.append_turn.assert_awaited_once()

    async def test_owned_sql_checks_user_even_admin_and_takes_write_lock(self):
        db=SimpleNamespace(scalars=AsyncMock(return_value=SimpleNamespace(one_or_none=lambda:None)))
        with self.assertRaises(HTTPException):await owned(db,actor(),"321",lock=True)
        sql=str(db.scalars.await_args.args[0])
        self.assertIn("user_id",sql);self.assertIn("FOR UPDATE",sql)

    async def test_invalid_account_rejected_without_reading_session(self):
        db=SimpleNamespace(scalars=AsyncMock(return_value=SimpleNamespace(one_or_none=lambda:None)))
        with self.assertRaises(HTTPException) as error:await current_actor_in_transaction(db,actor(),lock=True)
        self.assertEqual(error.exception.status_code,401);self.assertEqual(db.scalars.await_count,1)


class ApiTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.app=FastAPI();self.app.include_router(router)
        self.app.state.chat_session_service=SimpleNamespace(messages=AsyncMock(return_value=[]))
        self.app.dependency_overrides[get_current_user]=actor

    async def test_invalid_path_ids_do_not_call_service(self):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url="http://test") as api:
            for value in ("0","01",str(2**63),"abc"):
                self.assertEqual((await api.get("/ai/sessions/"+value+"/messages")).status_code,422)
            self.assertEqual((await api.get("/ai/sessions/123/messages")).status_code,200)
        self.app.state.chat_session_service.messages.assert_awaited_once()

    async def test_missing_code_blocks_all_session_routes(self):
        self.app.dependency_overrides[get_current_user]=lambda:Principal(123,"tester",None,(USER,),"sid")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url="http://test") as api:
            for method,path,body in (("GET","/ai/sessions",None),("POST","/ai/sessions",{}),
                ("GET","/ai/sessions/123/messages",None),("PATCH","/ai/sessions/123",{"title":"x"}),("DELETE","/ai/sessions/123",None)):
                self.assertEqual((await api.request(method,path,json=body)).status_code,403)
