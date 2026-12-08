"""V10查询只使用当前获授权发布来源，不把派生索引当作权限事实。"""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime

from fastapi import HTTPException
from sqlalchemy import select, exists
from app.models.collaboration import RevisionOperation

from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.pipeline.search_document import utc_time
from app.services.document_access import visibility_filter
from app.services.team_access import team_availability


def publication_fields(doc: Document) -> dict:
    """PG字段规范化为索引/图共同采用的字符串ID与UTC发布时间。"""
    return {
        "id": str(doc.id), "title": doc.title, "summary": doc.summary,
        "categoryId": None if doc.category_id is None else str(doc.category_id),
        "authorId": None if doc.author_id is None else str(doc.author_id),
        "teamId": None if doc.team_id is None else str(doc.team_id),
        "status": int(doc.status), "isPublic": doc.is_public,
        "publishTime": utc_time(doc.publish_time).isoformat() if doc.publish_time else None,
    }


def source_key(doc: Document) -> str:
    """发布元数据的筛选键；不替代实时PG授权或消费者的正文版本核验。"""
    fields = {**publication_fields(doc), "contentId": doc.content_id, "tags": doc.tags}
    return hashlib.sha256(json.dumps(fields, ensure_ascii=True, sort_keys=True,
                                    separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class QuerySource:
    """脱离ORM会话的来源；fingerprint同时保护响应元数据与查询总数。"""

    id: str
    key: str
    fields: dict
    metadata: dict
    content_id: str | None = None
    """内部正文关联；V11核验块用，不放入HTTP搜索元数据。"""
    updated_at: datetime | None = None
    """PG原文更新时间，仅用于V12日期/最近文档及快照复核，不改sourceKey。"""

    @classmethod
    def from_document(cls, doc: Document):
        """在PG会话关闭前冻结权限、发布字段和待返回元数据。"""
        fields = publication_fields(doc)
        return cls(str(doc.id), source_key(doc), fields, {
            "id": str(doc.id), "title": doc.title, "summary": doc.summary,
            "categoryId": fields["categoryId"], "tags": doc.tags, "authorId": fields["authorId"],
            "teamId": fields["teamId"], "isPublic": fields["isPublic"],
            "status": int(doc.status), "publishTime": fields["publishTime"],
        }, doc.content_id, utc_time(doc.updated_at))


class QueryScope:
    """有界读取范围；不在网络查询期间持PG行锁或跨库事务。"""

    def __init__(self, sessions, config):
        self.sessions, self.config = sessions, config

    async def read(self, actor, *, category_id=None, author_id=None):
        statement = select(Document).where(Document.deleted.is_(False),
                                            Document.status == DocumentStatus.Published,
                                            ~exists(select(RevisionOperation.id).where(RevisionOperation.document_id==Document.id,RevisionOperation.state.in_(['pending','conflict']))))
        visible = visibility_filter(actor)
        if visible is not None:
            statement = statement.where(visible)
        if category_id is not None:
            statement = statement.where(Document.category_id == int(category_id))
        if author_id is not None:
            statement = statement.where(Document.author_id == int(author_id))
        statement = statement.order_by(Document.id).limit(self.config.query_source_limit + 1)
        async with self.sessions() as db:
            documents = list((await db.scalars(statement)).all())
            if len(documents) > self.config.query_source_limit:
                raise HTTPException(503, "可检索来源超过当前查询预算，请缩小范围")
            active = await team_availability(db, [doc.team_id for doc in documents])
            result = []
            for doc in documents:
                source = QuerySource.from_document(doc)
                source.metadata["teamAvailable"] = None if doc.team_id is None else doc.team_id in active
                result.append(source)
            return tuple(result)


def actor_fingerprint(actor):
    """权限与角色实时改变时重查；不将请求起点上下文一直当作当前身份。"""
    return actor.user_id, actor.session_id, actor.role_codes, actor.permissions, actor.team_ids


class AuthorizedQueryService:
    """范围→派生查询→重新认证/复查；变更重查一次，再变明确409。"""

    def __init__(self, scope, search, graph):
        self.scope, self.search, self.graph = scope, search, graph

    async def execute(self, actor, reauthenticate, query, *, category_id=None, author_id=None):
        for _ in range(2):
            before = await self.scope.read(actor, category_id=category_id, author_id=author_id)
            result = await query(before)
            current_actor = await reauthenticate()
            after = await self.scope.read(current_actor, category_id=category_id, author_id=author_id)
            if before == after and actor_fingerprint(actor) == actor_fingerprint(current_actor):
                return result
            actor = current_actor
        raise HTTPException(409, "查询期间权限或发布来源改变，请重新查询")
