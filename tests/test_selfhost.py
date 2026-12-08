"""Cloud/OSS protocol differences and closed memory-generation boundaries."""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4
import httpx
from pydantic import ValidationError
from app.core.config import Settings
from app.models.memory import AiMemoryScope, AiLocalMemoryScope
from app.services.long_memory import Mem0Client, LongMemory


def config(**kwargs):
    return Settings(_env_file=None, mongo_uri='mongodb://localhost',
        mem0_enabled=True, mem0_provider='selfhosted',mem0_host='http://khub-mem0:8000',
        mem0_api_key='fixture-local-token-only',**kwargs)


class SettingsTests(unittest.TestCase):
    def test_fixed_private_service_urls(self):
        value=config(langfuse_base_url='http://khub-langfuse-web:3000')
        self.assertEqual(value.mem0_provider,'selfhosted')
        for provider, host in [('cloud','http://khub-mem0:8000'),('selfhosted','https://api.mem0.ai'),
                              ('selfhosted','http://arbitrary.example:8000')]:
            with self.subTest(provider=provider,host=host), self.assertRaises(ValidationError):
                Settings(_env_file=None,mongo_uri='mongodb://localhost',mem0_provider=provider,mem0_host=host)

    def test_remote_http_langfuse_still_rejected(self):
        with self.assertRaises(ValidationError):config(langfuse_base_url='http://example.com')

    def test_separate_scope_tables_and_indexes(self):
        local=LongMemory(None,None,config())
        cloud=LongMemory(None,None,Settings(_env_file=None,mongo_uri='mongodb://localhost'))
        self.assertIs(local.scope_model,AiLocalMemoryScope)
        self.assertIs(cloud.scope_model,AiMemoryScope)
        self.assertTrue({i.name for i in AiMemoryScope.__table__.indexes}.isdisjoint(
            {i.name for i in AiLocalMemoryScope.__table__.indexes}))


class ClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.scope={'id':str(uuid4()),'kind':'profile'}
        self.memory_id=str(uuid4())

    def row(self, **overrides):
        return {'id':self.memory_id,'memory':'用户喜欢简短回复','user_id':'kh-user-5',
            'run_id':'kh-local-v1-'+self.scope['id'],
            'metadata':{'kh_scope':self.scope['id'],'kh_user':'5','kh_kind':'profile'},**overrides}

    async def test_oss_search_flat_filters_and_api_key(self):
        def handle(request):
            self.assertEqual(request.headers['X-API-Key'],'fixture-local-token-only')
            self.assertNotIn('Authorization',request.headers)
            self.assertEqual(request.url.path,'/search')
            body=json.loads(request.content)
            self.assertEqual(body['filters'],{'user_id':'kh-user-5','run_id':'kh-local-v1-'+self.scope['id']})
            return httpx.Response(200,json={'results':[self.row()]})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            result=await Mem0Client(http,config()).search(5,self.scope,'我的偏好')
        self.assertEqual(result,[{'kind':'profile','text':'用户喜欢简短回复'}])

    async def test_oss_add_uses_supported_prompt_and_scoped_metadata(self):
        def handle(request):
            self.assertEqual(request.url.path,'/memories')
            body=json.loads(request.content)
            self.assertIn('prompt',body)
            self.assertNotIn('custom_instructions',body)
            self.assertEqual(body['messages'],[{'role':'user','content':'以后回答简短'}])
            self.assertEqual(body['metadata']['kh_scope'],self.scope['id'])
            return httpx.Response(200,json={'results':[]})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            await Mem0Client(http,config()).add(5,self.scope,'以后回答简短')

    async def test_oss_delete_only_validated_ids_and_exact_scope(self):
        calls=[]
        def handle(request):
            calls.append(request)
            if request.method=='GET':
                self.assertEqual(request.url.params['user_id'],'kh-user-5')
                self.assertEqual(request.url.params['run_id'],'kh-local-v1-'+self.scope['id'])
                self.assertEqual(request.url.params['top_k'],'20')
                return httpx.Response(200,json={'results':[self.row()]})
            self.assertEqual(request.method,'DELETE')
            self.assertEqual(request.url.path,'/memories/'+self.memory_id)
            return httpx.Response(200,json={'message':'deleted'})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            await Mem0Client(http,config()).delete(5,self.scope)
        self.assertEqual(len(calls),2)

    async def test_mixed_ownership_stops_all_deletions(self):
        calls=[]
        def handle(request):
            calls.append(request.method)
            return httpx.Response(200,json={'results':[self.row(),self.row(user_id='kh-user-6')]})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            with self.assertRaises(ValueError):await Mem0Client(http,config()).delete(5,self.scope)
        self.assertEqual(calls,['GET'])

    async def test_scope_queries_use_only_current_store(self):
        from sqlalchemy.dialects import postgresql
        from unittest.mock import patch
        from test_v11 import actor
        statements=[]
        class DB:
            async def __aenter__(self):return self
            async def __aexit__(self,*args):pass
            async def scalar(self,statement):
                statements.append(str(statement.compile(dialect=postgresql.dialect())))
                return 0
        service=LongMemory(lambda:DB(),SimpleNamespace(configured=True),config())
        with patch('app.services.long_memory.current_actor_in_transaction',new=AsyncMock()):
            self.assertEqual((await service.status(actor()))['pendingCleanup'],0)
        self.assertIn('kh_ai_memory_scope_local',statements[0])
        self.assertNotIn('kh_ai_memory_scope.',statements[0])


if __name__=='__main__':unittest.main()
