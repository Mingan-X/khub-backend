"""V21参数/授权边界，真实并发与跨库故障另见verify_v21_integrity。"""
import unittest
from unittest.mock import AsyncMock
from types import SimpleNamespace
from pydantic import ValidationError
from app.schemas.collaboration import CategoryCreate,CategoryUpdate,Broadcast,ShareCreate,CommentCreate
from app.schemas.document_body import CreateDocumentBody,UpdateDocumentBody
from app.models.collaboration import Comment
from app.services.collaboration import view,CollaborationService
from app.core.security import Principal


class ValidationTests(unittest.TestCase):
    def test_category_blank_nul_cycle_input_shape(self):
        for body in ({'name':'   '},{'name':'x\x00'},{'name':'x','parentId':'-1'},{'name':'x','parentId':str(2**63)}):
            with self.assertRaises(ValidationError):CategoryCreate.model_validate(body)
        self.assertEqual(CategoryCreate(name=' x ').name,'x')
        self.assertEqual(CategoryUpdate(description=None).model_fields_set,{'description'})
        with self.assertRaises(ValidationError):CategoryUpdate(name=None)

    def test_share_default_and_explicit_permanent(self):
        self.assertEqual(ShareCreate().expire_days,7)
        self.assertFalse(ShareCreate().permanent)
        self.assertTrue(ShareCreate(permanent=True).permanent)
        with self.assertRaises(ValidationError):ShareCreate(expireDays=366)
        with self.assertRaises(ValidationError):ShareCreate(password='x'*33)

    def test_empty_broadcast_never_means_all(self):
        with self.assertRaises(ValidationError):Broadcast(title='t',content='c')
        with self.assertRaises(ValidationError):Broadcast(title='t',content='c',scope='all',userIds=['1'])
        with self.assertRaises(ValidationError):Broadcast(title=' ',content='c',scope='all')
        self.assertEqual(Broadcast(title='t',content='c',userIds=['1','1']).user_ids,['1'])
        self.assertEqual(Broadcast(title='t',content='c',scope='all').scope,'all')

    def test_body_nul_rejected_but_formula_and_whitespace_preserved(self):
        for factory,payload in [(CreateDocumentBody,{'title':'a','content':'a\x00'}),(UpdateDocumentBody,{'summary':'b\x00'})]:
            with self.assertRaises(ValidationError):factory(**payload)
        content='  $x$\n\n    code\n'
        self.assertEqual(CreateDocumentBody(title='a',content=content).content,content)

    def test_nullable_ids_remain_json_null(self):
        row=Comment(id=123,document_id=456,user_id=789,user_name='synthetic',content='text',parent_id=None,deleted=False)
        value=view(row)
        self.assertIsNone(value['parentId']);self.assertEqual(value['documentId'],'456')


class NotificationTests(unittest.IsolatedAsyncioTestCase):
    async def test_notification_failure_does_not_escape_or_retry_interaction(self):
        class Broken:
            def __call__(self):raise RuntimeError('private synthetic payload must not leak')
        service=CollaborationService(Broken())
        with self.assertLogs('app.services.collaboration',level='WARNING') as logs:
            await service.notify({'id':1,'title':'private title','author_id':2},Principal(3,'synthetic',None,(),'sid'),'comment','private text')
        self.assertNotIn('private',str(logs.output));self.assertIn('RuntimeError',str(logs.output))

    async def test_self_action_never_opens_notification_transaction(self):
        factory=AsyncMock()
        await CollaborationService(factory).notify({'id':1,'title':'t','author_id':2},Principal(2,'self',None,(),'sid'),'like')
        factory.assert_not_called()
