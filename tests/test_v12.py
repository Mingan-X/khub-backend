"""V12全景语义/来源边界/并发/预算与真实ASGI CORS；跨库证据另验收。"""

import asyncio
import copy
import unittest
from datetime import datetime, timezone, timedelta
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
from fastapi import FastAPI, Depends, HTTPException
from pydantic import ValidationError
from app.api.auth import default_auth_guard, public, get_current_user
from app.api.query import router
from app.core.config import Settings
from app.core.cors import configure_cors
from app.core.security import Principal, USER
from app.pipeline.graph_build import GraphBuildService
from app.schemas.graph_overview import GraphOverviewQuery
from app.services.graph_overview import GraphOverviewService, DOCUMENTS, MENTIONS, RELATIONS, REVISION
from app.services.query_scope import QuerySource, AuthorizedQueryService
from test_v10 import document


def config(**values):
    return Settings(_env_file=None, mongo_uri="mongodb://localhost", **values)


def actor():
    return Principal(789, "tester", None, (USER,), "sid", permissions=("search",))


def source(doc_id=123, **values):
    return QuerySource.from_document(document(id=doc_id, **values))


def evidence():
    """同名实体跨两篇文档，关系各有明确块来源。"""
    sources = [source(123, tags=" tagA,tagA，tagB, ", title="First"),
               source(456, title="Second", tags="tagC", updated_at=datetime(2026,11,19,10))]
    mentions = [{"documentId": doc, "chunkId": "chunk"+doc, "name": name,
                 "type": "ORGANIZATION" if doc == "123" else "PERSON",
                 "description": "firstDescription" if doc == "123" else "secondDescription"}
                for doc in ("123", "456") for name in ("A", "B")]
    relations = [{"documentId": doc, "chunkId": "chunk"+doc, "source": "A", "target": "B", "relation": relation}
                 for doc, relation in (("123", "USES"), ("456", "CONFLICTS_WITH"))]
    return sources, {"documents": [{"id":"123"},{"id":"456"}], "mentions": mentions, "relations": relations, "changed":False}


class ContractTests(unittest.TestCase):
    def test_defaults_names_limits_and_blank(self):
        query=GraphOverviewQuery(keyword=" ", entityType=" PERSON ")
        self.assertIsNone(query.keyword);self.assertEqual(query.entity_type,"PERSON");self.assertEqual(query.doc_limit,24)
        GraphOverviewQuery(docLimit=80)
        for value in (0,81,True,1.5):
            with self.assertRaises(ValidationError):GraphOverviewQuery(docLimit=value)
        with self.assertRaises(ValidationError):GraphOverviewQuery(userId="123")

    def test_time_offset_normalization_and_reversed_range(self):
        query=GraphOverviewQuery.model_validate({"from":"2026-11-19T10:00:00+08:00","to":"2026-11-19T02:00:00Z"})
        self.assertEqual(query.from_,query.to);self.assertEqual(query.from_.utcoffset(),timedelta(0))
        for values in ({"from":"2026-11-19"},{"from":"2026-11-19T10:00:00"},{"from":"1234567890"},
                       {"from":1234},{"from":"2026-11-19T02:00:00Z","to":"2026-11-18T02:00:00Z"}):
            with self.assertRaises(ValidationError):GraphOverviewQuery.model_validate(values)

    def test_cors_defaults_empty_list_and_normalized_duplicates(self):
        self.assertEqual(len(config().cors_allowed_origins),2)
        self.assertEqual(config(cors_allowed_origins=[]).cors_allowed_origins,[])
        self.assertEqual(config(cors_allowed_origins=["https://EXAMPLE.com:443","https://example.com"]).cors_allowed_origins,["https://example.com"])

    def test_cors_rejects_wildcard_null_paths_credentials_and_bad_ports(self):
        for value in ("*","null","http://*.example.com","http://x/","http://x/path","http://x?","http://x#",
                      "http://user:pass@x","http://x:99999","ftp://x"," http://x","http://x\\evil"):
            with self.subTest(value=value),self.assertRaises(ValidationError):config(cors_allowed_origins=[value])

    def test_updated_at_in_scope_comparison_not_source_key(self):
        old=source();new=source(updated_at=datetime(2026,11,19,10))
        self.assertEqual(old.key,new.key);self.assertNotEqual(old,new)
        self.assertEqual(old.updated_at.hour,2)


class AssemblyTests(unittest.TestCase):
    def setUp(self):
        self.sources,self.data=evidence();self.service=GraphOverviewService(None,config())

    def result(self, **query):
        return self.service.assemble(GraphOverviewQuery(**query),self.sources,self.data).model_dump(mode="json",by_alias=True)

    def test_nodes_edges_tags_counts_and_no_chunks_or_dangling_edges(self):
        result=self.result();stats=result["stats"]
        self.assertEqual((stats["documentCount"],stats["entityCount"],stats["tagCount"]),(2,2,3))
        self.assertEqual((stats["mentionCount"],stats["relatedCount"],stats["nodeCount"],stats["edgeCount"]),(4,2,7,9))
        ids={node["id"] for node in result["nodes"]}
        self.assertTrue(all(edge["source"] in ids and edge["target"] in ids for edge in result["edges"]))
        self.assertEqual({node["kind"] for node in result["nodes"]},{"document","entity","tag"})

    def test_global_stats_not_filtered_but_canvas_is_limited(self):
        result=self.result(docLimit=1)
        self.assertEqual(result["stats"]["documentCount"],2)
        self.assertEqual([node["documentId"] for node in result["nodes"] if node["kind"]=="document"],["456"])
        self.assertEqual(result["stats"]["tagCount"],1)
        self.assertEqual([edge["relation"] for edge in result["edges"] if edge["kind"]=="related"],["CONFLICTS_WITH"])
        self.assertEqual(next(node for node in result["nodes"] if node["id"]=="entity:A")["description"],"secondDescription")

    def test_keyword_title_tag_entity_name_and_source_description(self):
        for keyword,expected in (("first","123"),("tagA","123"),("secondDescription","456")):
            result=self.result(keyword=keyword)
            self.assertEqual([n["documentId"] for n in result["nodes"] if n["kind"]=="document"],[expected])
        result=self.result(keyword="A",docLimit=1)
        self.assertEqual(sum(n["kind"]=="document" for n in result["nodes"]),1)

    def test_time_filter_uses_pg_utc_and_preserves_recent_all_scope(self):
        result=self.result(**{"from":"2026-11-18T02:00:00Z","to":"2026-11-18T02:00:00Z"})
        self.assertEqual([n["documentId"] for n in result["nodes"] if n["kind"]=="document"],["123"])
        self.assertEqual(result["recentNodes"][0]["id"],"doc:456")
        self.assertEqual(result["stats"]["documentCount"],2)

    def test_entity_type_filters_mentions_without_removing_document_tags(self):
        result=self.result(entityType="ORGANIZATION")
        self.assertEqual(sum(n["kind"]=="document" for n in result["nodes"]),2)
        self.assertEqual([e["relation"] for e in result["edges"] if e["kind"]=="related"],["USES"])
        self.assertTrue(all(n["description"]=="firstDescription" for n in result["nodes"] if n["kind"]=="entity"))
        self.assertEqual(self.result(entityType="UNKNOWN")["stats"]["entityCount"],2)

    def test_stats_type_selection_hot_count_and_stable_order(self):
        result=self.result()
        self.assertEqual(result["stats"]["entityTypes"],[{"type":"ORGANIZATION","count":2}])
        self.assertEqual(result["topEntities"][0],{"name":"A","type":"ORGANIZATION","degree":2})
        self.data["documents"].reverse();self.data["mentions"].reverse();self.data["relations"].reverse()
        self.assertEqual(self.result(),result)

    def test_unselected_source_relation_not_leaked_through_visible_endpoints(self):
        result=self.result(keyword="First")
        self.assertEqual([e["relation"] for e in result["edges"] if e["kind"]=="related"],["USES"])
        self.assertNotIn("secondDescription",str(result["nodes"]))

    def test_multiple_evidence_deduplicates_canvas_relation_not_stats(self):
        self.data["relations"][1]["relation"]="USES"
        result=self.result()
        self.assertEqual(result["stats"]["relatedCount"],2)
        self.assertEqual(len([e for e in result["edges"] if e["kind"]=="related"]),1)

    def test_relation_with_wrong_chunk_or_missing_endpoint_refused(self):
        self.data["relations"][0]["chunkId"]="other"
        with self.assertRaises(ValueError):self.result()

    def test_empty_graph_and_no_matches_are_distinct(self):
        result=self.result(keyword="absent")
        self.assertEqual(result["nodes"],[]);self.assertEqual(result["stats"]["documentCount"],2)
        self.data={"documents":[],"mentions":[],"relations":[]}
        result=self.result();self.assertEqual(result["stats"]["documentCount"],0)
        self.assertEqual(result["topEntities"],[]);self.assertEqual(result["recentNodes"],[])

    def test_node_and_edge_budget_fail_instead_of_truncated_stats(self):
        for values in ({"graph_overview_node_limit":2},{"graph_overview_edge_limit":1}):
            self.service=GraphOverviewService(None,config(**values))
            with self.assertRaises(HTTPException) as error:self.result()
            self.assertEqual(error.exception.status_code,503)

    def test_related_display_cap_does_not_truncate_authorized_evidence_count(self):
        self.sources=self.sources[:1]
        self.data["documents"]=[{"id":"123"}]
        names=["Entity"+str(index).zfill(2) for index in range(30)]
        self.data["mentions"]=[{"documentId":"123","chunkId":"chunk123","name":name,
                                "type":"CONCEPT","description":"visible"} for name in names]
        self.data["relations"]=[{"documentId":"123","chunkId":"chunk123","source":left,
                                 "target":right,"relation":"RELATED_TO"}
                                for index,left in enumerate(names) for right in names[index+1:]]
        result=self.result()
        self.assertEqual(result["stats"]["relatedCount"],435)
        self.assertEqual(sum(edge["kind"]=="related" for edge in result["edges"]),400)


class ReadTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.sources,self.data=evidence()
        self.revisions=[1,1];self.queries=[]
        async def run(tx,statement,**params):
            self.queries.append((statement,params))
            if statement==REVISION:return [{"revision":self.revisions.pop(0)}]
            return self.data[{DOCUMENTS:"documents",MENTIONS:"mentions",RELATIONS:"relations"}[statement]]
        async def operate(callback,write):
            self.assertFalse(write)
            return await callback(object())
        self.graph=SimpleNamespace(namespace="test-only",_run=AsyncMock(side_effect=run),_operate=AsyncMock(side_effect=operate))
        self.service=GraphOverviewService(self.graph,config())

    async def test_read_queries_have_source_namespace_and_bound_limits(self):
        result=await self.service.overview(GraphOverviewQuery(),self.sources)
        self.assertEqual(result.stats.document_count,2)
        for statement,params in self.queries:
            self.assertEqual(params["ns"],"test-only")
            self.assertNotIn("SET ",statement)
            if statement!=REVISION:
                self.assertIn("d.publishTime=s.publishTime",statement)
                self.assertEqual(params["evidenceLimit"],20001)
                self.assertEqual(len(params["sources"]),2)

    async def test_graph_revision_change_retries_full_read_once(self):
        self.revisions=[1,2,2,2]
        result=await self.service.overview(GraphOverviewQuery(),self.sources)
        self.assertEqual(result.stats.document_count,2);self.assertEqual(self.graph._operate.await_count,2)

    async def test_continuous_graph_change_returns_409(self):
        self.revisions=[1,2,2,3]
        with self.assertRaises(HTTPException) as error:await self.service.overview(GraphOverviewQuery(),self.sources)
        self.assertEqual(error.exception.status_code,409)

    async def test_evidence_overflow_returns_503_not_partial(self):
        self.service.config=config(graph_overview_evidence_limit=3)
        with self.assertRaises(HTTPException) as error:await self.service.overview(GraphOverviewQuery(),self.sources)
        self.assertEqual(error.exception.status_code,503)
        self.assertFalse(any(statement==RELATIONS for statement,_ in self.queries))

    async def test_driver_failure_is_503_no_exception_body_leak(self):
        self.graph._operate.side_effect=RuntimeError("secret body")
        with self.assertLogs(level="WARNING"),self.assertRaises(HTTPException) as error:
            await self.service.overview(GraphOverviewQuery(),self.sources)
        self.assertEqual(error.exception.status_code,503);self.assertNotIn("secret",error.exception.detail)

    async def test_cancellation_closes_real_graph_service_session(self):
        entered=asyncio.Event()
        async def blocked(*args,**kwargs):entered.set();await asyncio.Event().wait()
        session=SimpleNamespace(execute_read=AsyncMock(side_effect=blocked),close=AsyncMock(),cancel=MagicMock())
        graph=GraphBuildService(SimpleNamespace(session=lambda **kwargs:session),config(),None,None)
        task=asyncio.create_task(GraphOverviewService(graph,config()).overview(GraphOverviewQuery(),self.sources))
        await asyncio.wait_for(entered.wait(),2);task.cancel()
        with self.assertRaises(asyncio.CancelledError):await task
        session.cancel.assert_called_once();session.close.assert_awaited_once()

    async def test_pg_update_requeries_stats_and_canvas_together(self):
        scope=SimpleNamespace(read=AsyncMock(side_effect=[self.sources,[],[],[]]))
        query=AsyncMock(side_effect=[{"nodes":["old"],"stats":{"documentCount":2}}, {"nodes":[],"stats":{"documentCount":0}}])
        result=await AuthorizedQueryService(scope,None,None).execute(actor(),AsyncMock(return_value=actor()),query)
        self.assertEqual(result,{"nodes":[],"stats":{"documentCount":0}})


class CorsAndRouteTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.app=FastAPI(dependencies=[Depends(default_auth_guard)])
        self.app.include_router(router)
        self.auth=SimpleNamespace(current=AsyncMock(return_value=actor()))
        self.app.state.auth_service=self.auth
        self.app.state.authorized_query_service=SimpleNamespace(execute=AsyncMock(return_value={
            "nodes":[],"edges":[],"stats":{"nodeCount":0,"edgeCount":0,"documentCount":0,"entityCount":0,
            "tagCount":0,"mentionCount":0,"relatedCount":0,"entityTypes":[]},"topEntities":[],"recentNodes":[],"entityTypes":[]}),graph=object())
        @self.app.get("/status/{code}")
        @public
        async def status(code:int):
            if code!=200:raise HTTPException(code,"controlled")
            return {"ok":True}
        configure_cors(self.app,config())

    async def request(self,method,path,**kwargs):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url="http://test") as client:
            return await client.request(method,path,**kwargs)

    async def test_anonymous_preflight_then_real_request_requires_bearer(self):
        origin="http://localhost:5173"
        result=await self.request("OPTIONS","/graph/overview",headers={"Origin":origin,"Access-Control-Request-Method":"GET",
            "Access-Control-Request-Headers":"authorization,content-type"})
        self.assertEqual(result.status_code,200);self.auth.current.assert_not_awaited()
        self.assertEqual(result.headers["access-control-allow-origin"],origin)
        self.assertNotIn("access-control-allow-credentials",result.headers)
        result=await self.request("GET","/graph/overview",headers={"Origin":origin})
        self.assertEqual(result.status_code,401);self.assertEqual(result.headers["access-control-allow-origin"],origin)

    async def test_actual_bearer_success_exposed_modes_and_date_contract(self):
        result=await self.request("GET","/graph/overview",headers={"Origin":"http://127.0.0.1:5173","Authorization":"Bearer test"},
            params={"from":"2026-11-19T02:00:00Z"})
        self.assertEqual(result.status_code,200)
        self.assertIn("X-RAG-Rerank",result.headers["access-control-expose-headers"])
        self.assertIn("Origin",result.headers["vary"])
        result=await self.request("GET","/graph/overview",headers={"Origin":"http://localhost:5173","Authorization":"Bearer test"},params={"from":"yesterday"})
        self.assertEqual(result.status_code,422);self.assertIn("access-control-allow-origin",result.headers)

    async def test_disallowed_origins_methods_and_headers_preflight_rejected(self):
        variants=[{"Origin":value} for value in ("http://localhost:51730","http://localhost.evil:5173","null","https://evil.test")]
        variants += [{"Access-Control-Request-Method":"TRACE"},{"Access-Control-Request-Headers":"X-Unapproved"}]
        for override in variants:
            result=await self.request("OPTIONS","/graph/overview",headers={"Origin":"http://localhost:5173",
                "Access-Control-Request-Method":"GET",**override})
            self.assertEqual(result.status_code,400)
        self.auth.current.assert_not_awaited()

    async def test_empty_allowlist_and_direct_requests(self):
        app=FastAPI();configure_cors(app,config(cors_allowed_origins=[]))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            result=await client.options("/",headers={"Origin":"http://localhost:5173","Access-Control-Request-Method":"GET"})
            self.assertEqual(result.status_code,400)
        result=await self.request("GET","/status/200")
        self.assertEqual(result.status_code,200);self.assertNotIn("access-control-allow-origin",result.headers)

    async def test_handled_errors_have_cors_but_unapproved_origin_does_not(self):
        for code in (200,401,403,422,503):
            result=await self.request("GET","/status/"+str(code),headers={"Origin":"http://localhost:5173"})
            self.assertEqual(result.status_code,code);self.assertIn("access-control-allow-origin",result.headers)
        result=await self.request("GET","/status/200",headers={"Origin":"http://evil.test"})
        self.assertEqual(result.status_code,200);self.assertNotIn("access-control-allow-origin",result.headers)

    async def test_search_permission_still_required_with_allowed_origin(self):
        self.auth.current.return_value=replace(actor(),permissions=())
        result=await self.request("GET","/graph/overview",headers={"Origin":"http://localhost:5173","Authorization":"Bearer test"})
        self.assertEqual(result.status_code,403)
        self.app.state.authorized_query_service.execute.assert_not_awaited()
