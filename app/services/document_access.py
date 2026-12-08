"""文档对象权限：本人或已发布公开/有效团队，管理读与写职责分开。"""

from fastapi import HTTPException
from sqlalchemy import or_
from app.core.security import REVIEWER, Principal
from app.models.document import Document
from app.models.document_status import DocumentStatus
from app.services.team_access import accessible_teams
from app.models.rbac import Team


def visibility_filter(actor: Principal):
    """团队范围在同一SQL中按最新关系读取，count/page使用同一条件。"""
    if actor.is_admin or REVIEWER in actor.role_codes:
        return None
    return or_(Document.author_id == actor.user_id,
               (Document.status == DocumentStatus.Published) &
               (Document.is_public.is_(True) | Document.team_id.in_(accessible_teams(actor.user_id).with_only_columns(Team.id))))


def assert_readable(doc: Document, actor: Principal | None) -> None:
    """在读取 Mongo/签名图片前检查；内部非 HTTP 调用可使用受信任上下文。"""
    if actor is None or actor.is_admin or REVIEWER in actor.role_codes or doc.author_id == actor.user_id:
        return
    if not doc.deleted and doc.status == DocumentStatus.Published and (doc.is_public or doc.team_id in actor.team_ids):
        return
    raise HTTPException(403, "无权读取此文档")


def assert_writable(doc: Document, actor: Principal | None) -> None:
    """必须在文档写锁内调用；审核员身份不赋予他人文档的编辑权。"""
    if actor is not None and not actor.is_admin and doc.author_id != actor.user_id:
        raise HTTPException(403, "只能修改自己的文档")


def stamp_update(doc: Document, actor: Principal | None) -> None:
    if actor is not None:
        doc.update_by = actor.user_id
