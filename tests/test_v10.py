"""V10来源隔离、权限矩阵、竞态重查和全文合同；真实跨库另有隔离验收。"""

import copy
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from dataclasses import replace

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql
from app.api.auth import get_current_user
from app.api.documents import router as documents
from app.api.query import router as queries
from app.core.security import Principal, USER, REVIEWER, ADMIN
from app.core.config import Settings
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.pipeline.fulltext_document import build_fulltext_document
from app.pipeline.fulltext_index import FullTextIndexService
from app.pipeline.search_document import build_search_document
from app.pipeline.orchestrator import PipelineError
from app.schemas.query import SearchRequest, GraphSearch, GraphQuery
from app.services.query_scope import (source_key, publication_fields, QuerySource, QueryScope, AuthorizedQueryService)
from app.services.graph_query import GraphQueryService
from app.scripts.migrate_v10 import ADDED_GRANTS


def document(**changes):
    fields = dict(id=123, title="Policy", summary=None, category_id=None, author_id=789, team_id=None,
        content_id="507f1f77bcf86cd799439011", tags=None, status=1, deleted=False, is_public=True,
        view_count=0, like_count=0, comment_count=0, created_at=datetime(2026,11,18,10),
        updated_at=datetime(2026,11,18,10), publish_time=datetime(2026,11,18,10))
    return Document(**{**fields, **changes})


def actor(roles=(USER,), codes=("search",)):
    return Principal(789, "tester", None, roles, "sid", permissions=codes)


def config(**changes):
    return Settings(_env_file=None, mongo_uri="mongodb://localhost", **changes)


class Contracts(unittest.TestCase):
    def test_fulltext_keeps_tail_and_legacy_model_keeps_preview(self):
        body = "x"*1500 + "tailneedle"
        full = build_fulltext_document(document(), body, 2)
        self.assertEqual(full.content, body)
        self.assertEqual(full.body_version, 2)
        self.assertEqual(len(build_search_document(document(), body).content), 1000)
        with self.assertRaises(ValidationError):
            build_fulltext_document(document(), " ", 1)

    def test_source_key_changes_for_publish_visibility_tags_and_content_link(self):
        original = document()
        for fields in ({"publish_time":original.publish_time+timedelta(seconds=1)}, {"is_public":False},
                       {"title":"Other"}, {"content_id":"other"}, {"tags":"private"}, {"author_id":456}):
            self.assertNotEqual(source_key(original), source_key(document(**fields)))

    def test_irrelevant_fields_do_not_invalidate_source_key(self):
        self.assertEqual(source_key(document()), source_key(document(remark="changed", view_count=10, cover_image="image")))

    def test_source_time_uses_same_utc_as_graph_writer(self):
        self.assertEqual(publication_fields(document())["publishTime"], "2026-11-18T02:00:00+00:00")

    def test_query_validation_blank_ids_window_and_limits(self):
        for fields in ({"keyword":" "}, {"keyword":"x", "page":True}, {"keyword":"x", "pageSize":51},
                       {"keyword":"x", "authorId":"01"}, {"keyword":"x", "page":201, "pageSize":50}):
            with self.assertRaises(ValidationError):
                SearchRequest(**fields)
        SearchRequest(keyword="x", page=200, pageSize=50)
        for fields in ({"keyword":" "}, {"keyword":"x", "limit":201}):
            with self.assertRaises(ValidationError):
                GraphSearch(**fields)

    def test_mapping_is_distinct_ik_fulltext_with_keyword_source_key(self):
        mapping = FullTextIndexService._mapping()
        self.assertEqual(mapping["properties"]["content"]["search_analyzer"], "ik_smart")
        self.assertEqual(mapping["_meta"]["schema_version"], 2)
        self.assertEqual(config().elasticsearch_document_index, "kh_document_v10")
        self.assertEqual(len(ADDED_GRANTS), 3)


class SearchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.source = QuerySource.from_document(document())
        self.client = SimpleNamespace(search=AsyncMock(return_value={"hits": {"total": {"value":1,"relation":"eq"},
            "hits":[{"_id":"123","_score":3,"_source":{"id":"123","sourceKey":self.source.key},
                     "highlight":{"content":["tail <em>needle</em>"]}}]}}))
        self.service = FullTextIndexService(self.client, config())

    async def test_exact_total_source_filter_stable_order_and_no_full_body(self):
        result = await self.service.search(SearchRequest(keyword="needle"), (self.source,))
        kwargs = self.client.search.await_args.kwargs
        self.assertEqual(kwargs["query"]["bool"]["filter"], [{"terms":{"sourceKey":[self.source.key]}}])
        self.assertTrue(kwargs["track_total_hits"])
        self.assertEqual(kwargs["sort"][-1], {"id":"asc"})
        self.assertEqual(kwargs["highlight"]["encoder"], "html")
        self.assertNotIn("content", result["items"][0])
        self.assertEqual(result["total"], 1)

    async def test_empty_scope_still_calls_match_none_to_surface_service_failure(self):
        self.client.search.return_value = {"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}
        self.assertEqual((await self.service.search(SearchRequest(keyword="x"), ())) ["total"], 0)
        self.assertEqual(self.client.search.await_args.kwargs["query"], {"match_none":{}})

    async def test_partial_timeout_inexact_and_unverified_source_fail_closed(self):
        original = copy.deepcopy(self.client.search.return_value)
        variants = [dict(original, timed_out=True), dict(original, _shards={"failed":1}),
            {"hits":{"total":{"value":10000,"relation":"gte"},"hits":[]}}]
        wrong = copy.deepcopy(original);wrong["hits"]["hits"][0]["_source"]["sourceKey"] = "old"
        variants.append(wrong)
        for result in variants:
            self.client.search.return_value = result
            with self.assertRaises(HTTPException) as caught:
                await self.service.search(SearchRequest(keyword="x"), (self.source,))
            self.assertEqual(caught.exception.status_code, 503)

    async def test_unavailable_and_driver_error_do_not_appear_as_empty_success(self):
        self.client.search.side_effect = RuntimeError("secret body")
        for service in (self.service, FullTextIndexService(None, config())):
            with self.assertRaises(HTTPException) as caught:
                await service.search(SearchRequest(keyword="x"), ())
            self.assertEqual(caught.exception.status_code, 503)
            self.assertNotIn("secret", caught.exception.detail)

    async def test_broker_serialization_preserves_required_legacy_null_fields(self):
        from app.mq.rabbitmq import RabbitMQ
        from app.mq.messages import SearchIndexMessage
        mq = RabbitMQ(config())
        mq.search_exchange = SimpleNamespace(publish=AsyncMock())
        legacy = build_search_document(document(), "legacy")
        task = SearchIndexMessage(type="INDEX", document_id="123", document=legacy)
        await mq.publish(task)
        sent = mq.search_exchange.publish.await_args.args[0].body
        self.assertEqual(SearchIndexMessage.model_validate_json(sent), task)
        import json
        self.assertIn("summary", json.loads(sent)["document"])
        await mq.publish(SearchIndexMessage(type="INDEX", document_id="123"))
        self.assertNotIn("document", json.loads(mq.search_exchange.publish.await_args.args[0].body))


class ScopeTests(unittest.IsolatedAsyncioTestCase):
    async def test_pg_filters_visibility_status_before_limit(self):
        db = MagicMock(); db.__aenter__.return_value = db
        db.scalars = AsyncMock(return_value=MagicMock()); db.scalars.return_value.all.return_value = [document()]
        scope = QueryScope(lambda:db, config())
        await scope.read(actor(), category_id="456")
        sql = str(db.scalars.await_args.args[0].compile(dialect=postgresql.dialect()))
        self.assertIn("kh_document.deleted IS false", sql)
        self.assertIn("kh_document.is_public IS true", sql)
        self.assertIn("kh_document.author_id", sql)
        self.assertIn("kh_document.category_id", sql)
        self.assertIn("LIMIT", sql)

    async def test_scope_overflow_is_explicit_failure(self):
        db = MagicMock(); db.__aenter__.return_value = db
        db.scalars = AsyncMock(return_value=MagicMock()); db.scalars.return_value.all.return_value = [document(), document()]
        with self.assertRaises(HTTPException) as caught:
            await QueryScope(lambda:db, config(query_source_limit=1)).read(actor())
        self.assertEqual(caught.exception.status_code, 503)

    async def test_scope_change_requeries_whole_result_including_total(self):
        source = QuerySource.from_document(document())
        scope = SimpleNamespace(read=AsyncMock(side_effect=[(source,), (), (), ()]))
        service = AuthorizedQueryService(scope, None, None)
        query = AsyncMock(side_effect=[{"total":1,"items":["secret"]}, {"total":0,"items":[]}])
        result = await service.execute(actor(), AsyncMock(return_value=actor()), query)
        self.assertEqual(result, {"total":0,"items":[]})
        self.assertEqual(query.await_count, 2)

    async def test_continuous_change_returns_409(self):
        source = QuerySource.from_document(document())
        scope = SimpleNamespace(read=AsyncMock(side_effect=[(source,), (), (source,), ()]))
        with self.assertRaises(HTTPException) as caught:
            await AuthorizedQueryService(scope,None,None).execute(actor(), AsyncMock(return_value=actor()), AsyncMock())
        self.assertEqual(caught.exception.status_code, 409)

    async def test_session_revocation_prevents_returning_already_computed_result(self):
        scope = SimpleNamespace(read=AsyncMock(return_value=()))
        with self.assertRaises(HTTPException) as caught:
            await AuthorizedQueryService(scope,None,None).execute(actor(),
                AsyncMock(side_effect=HTTPException(401,"revoked")), AsyncMock(return_value=["secret"]))
        self.assertEqual(caught.exception.status_code, 401)


class GraphTests(unittest.IsolatedAsyncioTestCase):
    async def test_graph_failures_are_503(self):
        graph = SimpleNamespace(_operate=AsyncMock(side_effect=RuntimeError("private")), namespace="test")
        with self.assertRaises(HTTPException) as caught:
            await GraphQueryService(graph,config()).search(GraphSearch(keyword="x"), ())
        self.assertEqual(caught.exception.status_code,503)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.app = FastAPI();self.app.include_router(documents);self.app.include_router(queries)
        self.actor = actor(codes=())
        self.app.dependency_overrides[get_current_user] = lambda:self.actor

    async def request(self, method, path, **kwargs):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url="http://test") as api:
            return await api.request(method,path,**kwargs)

    async def test_missing_search_permission_blocks_all_queries_before_stores(self):
        for method,path,data in (("POST","/search",{"json":{"keyword":"x"}}),
            ("GET","/graph/nodes",{}), ("GET","/graph/edges",{}), ("GET","/graph/search?keyword=x",{})):
            self.assertEqual((await self.request(method,path,**data)).status_code,403)

    async def test_document_codes_required_even_for_owner(self):
        # 权限拒绝发生在协作者读取之前，因此无须接入数据库或正文替身。
        for method,path in (("GET","/documents"),("GET","/documents/123"),("DELETE","/documents/123"),
                            ("PUT","/documents/123/publish"),("PUT","/documents/123/archive")):
            self.assertEqual((await self.request(method,path)).status_code,403)

    async def test_review_code_does_not_replace_reviewer_role(self):
        self.actor = actor(codes=("document:review",))
        self.assertEqual((await self.request("GET","/documents/reviews/tasks")).status_code,403)


class PipelineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from test_v4 import PipelineTests
        self.fixture = PipelineTests();self.fixture.setUp()

    async def test_new_id_only_message_indexes_full_tail(self):
        from app.mq.messages import SearchIndexMessage
        f = self.fixture.fixture;f.body["content"] = "x"*1600+"tail"
        item = await self.fixture.dispatch(SearchIndexMessage(type="INDEX",document_id="123"))
        item.ack.assert_awaited_once()
        self.assertTrue(self.fixture.index.index_document.await_args.args[0].content.endswith("tail"))

    async def test_body_changes_between_reads_do_not_overwrite_index(self):
        f = self.fixture.fixture
        first = copy.deepcopy(f.body);second = {**first,"version":2,"content":"changed"}
        f.repository.get_by_content_id.side_effect = [first,second]
        with self.assertLogs(level="ERROR"):
            item = await self.fixture.dispatch()
        item.reject.assert_awaited_once_with(requeue=False)
        self.fixture.index.index_document.assert_not_awaited()

    async def test_deleted_or_wrong_owner_body_fails_without_empty_cleanup(self):
        f = self.fixture.fixture
        for fields in ({"deleted":True}, {"documentId":"456"}, {"version":True}):
            f.repository.get_by_content_id.side_effect = None
            f.repository.get_by_content_id.return_value = {**f.body, **fields}
            with self.assertLogs(level="ERROR"):
                item = await self.fixture.dispatch()
            item.reject.assert_awaited_once_with(requeue=False)
        self.fixture.index.delete_document.assert_not_awaited()
        self.fixture.index.index_document.assert_not_awaited()
