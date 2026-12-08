"""审核业务：文档锁在前、审核锁在后，同一个 PG 事务内结案。"""

from app.services.collaboration import pending_guard
from sqlalchemy.ext.asyncio import AsyncSession


from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.snowflake import next_snowflake_id_async
from app.models.document import Document
from app.models.document_review import DocumentReview, ReviewResult
from app.models.document_status import DocumentStatus
from app.pipeline.search_document import build_search_document
from app.schemas.review import QueryReviewTasksRequest, ReviewDecisionRequest
from app.schemas.document import PublishDocumentResponse
from app.repositories.document_content import DocumentContentRepository
from app.storage.s3 import S3Storage
from app.mq.rabbitmq import RabbitMQ
from app.services.document import (
    InvalidDocumentPublishError, cleanup_document_indexes, deliver_publication,
    load_publish_source, publication_response,
)
from app.core.security import ADMIN, REVIEWER, Principal
from app.services.document_access import assert_writable, stamp_update
from fastapi import HTTPException


class ReviewConflictError(ValueError):
    """重复提审/重复决策/版本过期；调用者应重新读取，而非盲目重试写入。"""


async def submit_document_review(db: AsyncSession, repository: DocumentContentRepository,
                                 storage: S3Storage | None, rabbitmq: RabbitMQ,
                                 document_id: int, *, actor: Principal | None = None) -> PublishDocumentResponse | None:
    """锁文档、检查正文、插流水与改状态一起提交；来自 Published 才清索引。"""
    try:
        async with db.begin():
            doc = (await db.scalars(select(Document).where(
                Document.id == document_id, Document.deleted.is_(False)).with_for_update())).one_or_none()
            if doc is None:
                return None
            assert_writable(doc, actor)
            if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db,doc.id)
            stamp_update(doc, actor)
            if doc.status == DocumentStatus.PendingReview:
                raise ReviewConflictError("文档已在待审中")
            if doc.status not in (DocumentStatus.Draft, DocumentStatus.Published, DocumentStatus.Archived):
                raise InvalidDocumentPublishError("当前状态不能提交审核")
            pending = (await db.scalars(select(DocumentReview).where(
                DocumentReview.document_id == document_id, DocumentReview.review_result.is_(None)))).one_or_none()
            if pending is not None:
                raise ReviewConflictError("该文档已有待审记录")
            source, rendered, version = await load_publish_source(repository, storage, doc)
            before = doc.status
            db.add(DocumentReview(id=await next_snowflake_id_async(), document_id=document_id,
                                  before_status=before, source_version=version))
            doc.status = DocumentStatus.PendingReview
            await db.flush()
            await db.refresh(doc)
            response = publication_response(doc, source, rendered)
    except IntegrityError as exc:
        if getattr(exc.orig, "sqlstate", None) == "23505":
            raise ReviewConflictError("审核记录冲突，请重新读取当前审核") from None
        raise
    if before == DocumentStatus.Published:
        response.cleanup_tasks = await cleanup_document_indexes(rabbitmq, document_id)
    return response


async def decide_document_review(db: AsyncSession, repository: DocumentContentRepository,
                                 storage: S3Storage | None, rabbitmq: RabbitMQ, review_id: int,
                                 payload: ReviewDecisionRequest, result: ReviewResult,
                                 *, actor: Principal | None = None) -> PublishDocumentResponse | None:
    """批准前验证源版本；文档状态与流水结案原子提交；提交后才投递三路。"""
    if actor is not None and not {ADMIN, REVIEWER}.intersection(actor.role_codes):
        raise HTTPException(403, "当前角色无权审核")
    if result not in (ReviewResult.Approved, ReviewResult.Rejected):
        raise InvalidDocumentPublishError("非法审核结果")
    if result == ReviewResult.Rejected and not (payload.review_comment or "").strip():
        raise InvalidDocumentPublishError("驳回意见不能为空")
    search_document = None
    async with db.begin():
        # 第一次只读取不可变 document_id，不锁流水；所有写路径仍按 doc→review 加锁。
        document_id = (await db.execute(select(DocumentReview.document_id).where(
            DocumentReview.id == review_id))).scalar_one_or_none()
        if document_id is None:
            return None
        doc = (await db.scalars(select(Document).where(
            Document.id == document_id, Document.deleted.is_(False)).with_for_update())).one_or_none()
        if doc is None:
            return None
        if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db,doc.id)
        review = (await db.scalars(select(DocumentReview).where(
            DocumentReview.id == review_id).with_for_update())).one_or_none()
        if review is None:
            return None
        if review.review_result is not None:
            raise ReviewConflictError("该审核任务已处理")
        if doc.status != DocumentStatus.PendingReview:
            raise ReviewConflictError("文档已不处于待审状态")
        source = rendered = ""
        if result == ReviewResult.Approved:
            source, rendered, version = await load_publish_source(repository, storage, doc)
            if version != review.source_version:
                raise ReviewConflictError("提审正文版本已变化，不能批准当前稿件")
            doc.status = DocumentStatus.Published
            doc.publish_time = func.now()
        else:
            doc.status = DocumentStatus.Draft
        review.review_result = result
        review.reviewer_id = None if payload.reviewer_id is None else int(payload.reviewer_id)
        review.reviewer_name = payload.reviewer_name or "审核员"
        if actor is not None:
            review.reviewer_id = actor.user_id
            review.reviewer_name = actor.real_name or actor.username
            stamp_update(doc, actor)
        review.review_comment = (payload.review_comment.strip() if result == ReviewResult.Rejected
                                 else payload.review_comment)
        review.reviewed_at = func.now()
        await db.flush()
        await db.refresh(doc)
        response = publication_response(doc, source, rendered)
        if result == ReviewResult.Approved:
            search_document = build_search_document(doc, source)
    if search_document is not None:
        return await deliver_publication(rabbitmq, response, search_document)
    return response


def active_review_filters():
    """未结案不等于有效待办；已删除的未结案流水只在历史中保留。"""
    return (DocumentReview.review_result.is_(None), Document.deleted.is_(False),
            Document.status == DocumentStatus.PendingReview)


async def list_review_tasks(db: AsyncSession, query: QueryReviewTasksRequest) -> tuple[list[DocumentReview], int]:
    """工作台分页使用同一筛选条件统计/取页，时间相同以 ID 稳定排序。"""
    statement = select(DocumentReview)
    if query.status == "pending":
        statement = statement.join(Document, Document.id == DocumentReview.document_id).where(*active_review_filters())
    else:
        result = ReviewResult.Approved if query.status == "approved" else ReviewResult.Rejected
        statement = statement.where(DocumentReview.review_result == result)
    total = (await db.execute(select(func.count()).select_from(statement.subquery()))).scalar_one()
    items = (await db.scalars(statement.order_by(DocumentReview.created_at.desc(), DocumentReview.id.desc())
                              .offset((query.page - 1) * query.page_size).limit(query.page_size))).all()
    return list(items), total


async def pending_review_count(db: AsyncSession) -> int:
    """仅统计活跃待办，不清除历史记录。"""
    return (await db.execute(select(func.count()).select_from(DocumentReview).join(
        Document, Document.id == DocumentReview.document_id).where(*active_review_filters()))).scalar_one()


async def current_document_review(db: AsyncSession, document_id: int) -> DocumentReview | None:
    """删除/不存在/已处理返回 null；不把历史 NULL 流水误当当前任务。"""
    return (await db.scalars(select(DocumentReview).join(Document, Document.id == DocumentReview.document_id)
                             .where(DocumentReview.document_id == document_id, *active_review_filters()))).one_or_none()


async def document_review_history(db: AsyncSession, document_id: int) -> list[DocumentReview]:
    """保留已删除文档的全部审核历史；不存在且无历史返回空列表。"""
    return list((await db.scalars(select(DocumentReview).where(DocumentReview.document_id == document_id)
                                  .order_by(DocumentReview.created_at.desc(), DocumentReview.id.desc()))).all())
