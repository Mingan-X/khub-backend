"""V15授权组合、绑定/状态与同步失败边界；实际多库/并发另验收。"""

import asyncio
import copy
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from fastapi import HTTPException, FastAPI
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects import postgresql
import httpx
from app.core.security import Principal, USER, ADMIN, REVIEWER
from app.models.document import Document
from app.models.rbac import Team
from app.services.document_access import assert_readable, assert_writable, visibility_filter
from app.services.team_access import validate_binding, accessible_teams
from app.services.visibility import VisibilityService, same_except_visibility
from app.services.query_scope import actor_fingerprint
from app.schemas.document import UpdateDocumentRequest, UploadParseRequest, CreateDocumentRequest
from app.api.auth import get_current_user
from app.api.rbac import teams, my_teams
from test_v6 import ReviewFixture
from test_v11 import fixture, config


def actor(user=11,roles=(USER,),teams=()):
    return Principal(user,'test',None,roles,'s',permissions=('document:list','document:edit','search'),team_ids=teams)


class ScopeTests(unittest.TestCase):
    def test_team_requires_published_and_has_no_write_or_parent_inheritance(self):
        doc=Document(id=123,author_id=22,team_id=7,is_public=False,status=1,deleted=False)
        assert_readable(doc,actor(teams=(7,)))
        for a in (actor(),actor(teams=(8,))):
            with self.assertRaises(HTTPException):assert_readable(doc,a)
        with self.assertRaises(HTTPException):assert_writable(doc,actor(teams=(7,)))
        for status in (0,2,3):
            doc.status=status
            with self.assertRaises(HTTPException):assert_readable(doc,actor(teams=(7,)))
            assert_readable(doc,actor(22));assert_readable(doc,actor(roles=(REVIEWER,)))

    def test_public_and_owner_are_independent_of_team_and_admin_write(self):
        doc=Document(id=123,author_id=22,team_id=7,is_public=True,status=1,deleted=False)
        assert_readable(doc,actor())
        doc.is_public=False
        assert_readable(doc,actor(22));assert_writable(doc,actor(roles=(ADMIN,)))

    def test_sql_live_enabled_teams_and_identity_fingerprint(self):
        sql=str(visibility_filter(actor()).compile(dialect=postgresql.dialect()))
        self.assertIn('kh_team.status',sql);self.assertIn('kh_team.deleted IS false',sql)
        self.assertIn('EXISTS',sql);self.assertIn('leader_id',sql);self.assertNotIn('parent_id',sql)
        self.assertNotEqual(actor_fingerprint(actor()),actor_fingerprint(actor(teams=(7,))))

    def test_vector_proof_ignores_only_visibility_not_body_or_publish_time(self):
        row=fixture()[2]
        self.assertTrue(same_except_visibility(row,row.model_copy(update={'team_id':'7','is_public':not row.is_public})))
        self.assertFalse(same_except_visibility(row,row.model_copy(update={'content':'changed'})))
        self.assertFalse(same_except_visibility(row,row.model_copy(update={'document_title':'changed'})))


class BindingTests(unittest.IsolatedAsyncioTestCase):
    async def test_leader_member_admin_and_invalid_team(self):
        db=MagicMock(spec=AsyncSession)
        db.scalars.return_value=MagicMock()
        row=Team(id=7,leader_id=22,status=1,deleted=False)
        db.scalars.return_value.one_or_none.return_value=row
        db.scalar.return_value=None
        await validate_binding(db,actor(22),7,lock=True)
        self.assertIsNotNone(db.scalars.await_args.args[0]._for_update_arg)
        await validate_binding(db,actor(roles=(ADMIN,)),7)
        with self.assertRaises(HTTPException):await validate_binding(db,actor(),7)
        db.scalar.return_value=11
        await validate_binding(db,actor(),7)
        db.scalars.return_value.one_or_none.return_value=None
        with self.assertRaises(HTTPException):await validate_binding(db,actor(roles=(ADMIN,)),7)
        await validate_binding(db,actor(),None)

    async def test_invalid_binding_before_upload_parser_or_mongo(self):
        from app.services.document import create_document, upload_file_document
        db=MagicMock(spec=AsyncSession);repo=SimpleNamespace(create=AsyncMock())
        with patch('app.services.document.validate_binding',AsyncMock(side_effect=HTTPException(403,'denied'))), patch('app.services.document.parse_uploaded_file',AsyncMock()) as parse:
            with self.assertRaises(HTTPException):await create_document(db,repo,CreateDocumentRequest(title='T',content='B',team_id='7'),actor=actor())
            with self.assertRaises(HTTPException):await upload_file_document(db,repo,None,None,SimpleNamespace(team_id='7'),b'file',actor=actor())
            parse.assert_not_awaited();repo.create.assert_not_awaited()


class VisibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_detail_discards_body_if_visibility_changes_during_read(self):
        from app.services.document import get_document_detail
        f,service=self.build()
        original=f.db.refresh.side_effect
        async def changed(doc):
            await original(doc)
            doc.is_public=not doc.is_public
        f.db.refresh.side_effect=changed
        with self.assertRaises(HTTPException) as caught:
            await get_document_detail(f.db,f.repository,123,f.storage,actor=actor())
        self.assertEqual(caught.exception.status_code,409)

    def build(self):
        from datetime import datetime
        f=ReviewFixture();f.doc.status=1;f.doc.author_id=11;f.doc.publish_time=datetime(2026,11,18,12)
        service=f.app.state.visibility_service
        service.synchronize=AsyncMock(return_value={'search':'synced','rag':'synced','graph':'synced'})
        return f,service

    async def test_published_only_visibility_no_body_or_publish_change(self):
        f,service=self.build();before=copy.deepcopy(f.body);published=f.doc.publish_time
        doc,states=await service.change(123,UpdateDocumentRequest(is_public=True),actor())
        self.assertEqual(doc.status,1);self.assertEqual(doc.publish_time,published)
        self.assertEqual(f.body,before);f.repository.update.assert_not_awaited();f.mq.publish.assert_not_awaited()
        self.assertIn('commit',f.events);service.synchronize.assert_awaited_once()
        self.assertEqual(states['rag'],'synced')

    async def test_pending_and_non_owner_rejected_without_sync(self):
        for a,status in ((actor(33),1),(actor(),3)):
            f,service=self.build();f.doc.status=status
            with self.assertRaises(HTTPException):await service.change(123,UpdateDocumentRequest(is_public=True),a)
            service.synchronize.assert_not_awaited()

    async def test_same_old_team_preserved_but_new_binding_revalidated(self):
        f,service=self.build();f.doc.team_id=7
        with patch('app.services.visibility.validate_binding',AsyncMock()) as validate:
            await service.change(123,UpdateDocumentRequest(team_id='7'),actor())
            validate.assert_not_awaited()
            await service.change(123,UpdateDocumentRequest(team_id='8'),actor())
            validate.assert_awaited_once()

    async def test_draft_no_pipeline_and_mixed_content_rejected_atomically(self):
        f,service=self.build();f.doc.status=0
        _,states=await service.change(123,UpdateDocumentRequest(is_public=True),actor())
        self.assertEqual(set(states.values()),{'not-required'});service.synchronize.assert_not_awaited()
        with self.assertRaises(HTTPException):await service.change(123,UpdateDocumentRequest(is_public=False,content='new'),actor())
        self.assertTrue(f.doc.is_public)

    async def test_partial_sync_failure_explicit_not_false_success(self):
        f,service=self.build()
        doc,states=await service.change(123,UpdateDocumentRequest(is_public=False),actor())
        service=VisibilityService(lambda:f.db,f.repository,SimpleNamespace(chunk=MagicMock(return_value=[])),None,None,None,config())
        f.body['documentId']='123'
        service.sync_search=AsyncMock(side_effect=RuntimeError('down'))
        service.sync_vector=AsyncMock();service.sync_graph=AsyncMock()
        from app.services.query_scope import source_key
        result=await service.synchronize(123,source_key(doc))
        self.assertEqual(result,{'search':'unconfirmed','rag':'synced','graph':'synced'})

    async def test_stale_followup_does_not_write_derived_indexes(self):
        f,service=self.build();service=VisibilityService(lambda:f.db,f.repository,None,None,None,None,config())
        service.sync_search=AsyncMock()
        result=await service.synchronize(123,'0'*64)
        self.assertEqual(set(result.values()),{'unconfirmed'});service.sync_search.assert_not_awaited()


class Routes(unittest.IsolatedAsyncioTestCase):
    async def test_mine_is_authenticated_but_admin_tree_stays_protected(self):
        app=FastAPI();app.include_router(my_teams);app.include_router(teams)
        app.state.team_service=SimpleNamespace(mine=AsyncMock(return_value=[]),tree=AsyncMock(return_value=[]))
        app.dependency_overrides[get_current_user]=lambda:actor()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            self.assertEqual((await client.get('/teams/mine')).status_code,200)
            self.assertEqual((await client.get('/teams/tree')).status_code,403)
        app.state.team_service.tree.assert_not_awaited()
