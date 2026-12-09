"""Development tunnel validation and memory isolation without external services."""
import json
import unittest
from uuid import uuid4
import httpx
from pydantic import ValidationError
from app.core.config import Settings
from app.services.long_memory import Mem0Client

def config(**updates):
    values=dict(_env_file=None,mongo_uri='mongodb://localhost',mem0_enabled=True,
                mem0_provider='selfhosted',mem0_host='http://khub-mem0:8000',
                mem0_api_key='fixture-dev-token')
    return Settings(**(values|updates))

class TunnelSettingsTests(unittest.TestCase):
    def test_fixed_tunnel_requires_namespace_and_matching_provider(self):
        value=config(mem0_host='http://127.0.0.1:18888/',mem0_namespace='dev-lenovo',
                     langfuse_base_url='http://127.0.0.1:18300/')
        self.assertEqual(value.mem0_host,'http://127.0.0.1:18888')
        for changes in [dict(mem0_host='http://127.0.0.1:18888'),
                        dict(mem0_provider='cloud',mem0_host='http://127.0.0.1:18888',mem0_namespace='dev'),
                        dict(mem0_host='http://127.0.0.1:18888@evil.example',mem0_namespace='dev'),
                        dict(mem0_host='http://127.0.0.1:18888/path',mem0_namespace='dev'),
                        dict(mem0_namespace='dev/other'),
                        dict(langfuse_base_url='http://127.0.0.1:18300@evil.example'),
                        dict(langfuse_base_url='http://127.0.0.1:18300/path')]:
            with self.subTest(changes=changes),self.assertRaises(ValidationError):config(**changes)

class MemoryEnvironmentTests(unittest.IsolatedAsyncioTestCase):
    async def test_same_user_scope_separated_in_add_search_and_delete(self):
        scope={'id':str(uuid4()),'kind':'profile'}
        rows={};requests=[]
        def handle(request):
            requests.append(request)
            if request.method=='POST' and request.url.path=='/memories':
                body=json.loads(request.content);identifier=str(uuid4())
                rows[identifier]={'id':identifier,'user_id':body['user_id'],'run_id':body['run_id'],
                                  'metadata':body['metadata'],'memory':body['messages'][0]['content']}
                return httpx.Response(200,json={'results':[]})
            if request.method=='DELETE':
                rows.pop(request.url.path.split('/')[-1]);return httpx.Response(200,json={})
            filters=json.loads(request.content)['filters'] if request.method=='POST' else dict(request.url.params)
            matches=[r for r in rows.values() if all(r[k]==filters[k] for k in ('user_id','run_id'))]
            return httpx.Response(200,json={'results':matches})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            production=Mem0Client(http,config());dev=Mem0Client(http,config(mem0_namespace='dev-lenovo'))
            self.assertEqual(production.identity(5,scope),{'user_id':'kh-user-5','run_id':'kh-local-v1-'+scope['id']})
            await production.add(5,scope,'production preference')
            await dev.add(5,scope,'development preference')
            self.assertEqual((await dev.search(5,scope,'preference'))[0]['text'],'development preference')
            self.assertEqual((await production.search(5,scope,'preference'))[0]['text'],'production preference')
            await dev.delete(5,scope)
            self.assertEqual(await dev.search(5,scope,'preference'),[])
            self.assertEqual(len(await production.search(5,scope,'preference')),1)
            self.assertEqual(len(rows),1)

    async def test_foreign_environment_or_missing_tag_stops_entire_delete_page(self):
        scope={'id':str(uuid4()),'kind':'profile'}
        dev=Mem0Client(None,config(mem0_namespace='dev-lenovo'))
        identity=dev.identity(5,scope)
        for bad_namespace in ('production',None):
            calls=[]
            good={'id':str(uuid4()),**identity,'metadata':{'kh_user':'5','kh_scope':scope['id'],
                  'kh_kind':'profile','kh_environment':'dev-lenovo'}}
            bad={**good,'id':str(uuid4()),'metadata':{**good['metadata'],'kh_environment':bad_namespace}}
            def handle(request):
                calls.append(request.method);return httpx.Response(200,json={'results':[good,bad]})
            async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
                dev.http=http
                with self.assertRaises(ValueError):await dev.delete(5,scope)
                self.assertEqual(calls,['GET'])
