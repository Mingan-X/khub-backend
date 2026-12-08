from sqlalchemy.ext.asyncio import AsyncSession
import asyncio
from app.models.document import Document
from sqlalchemy import func, select,update
from app.core.snowflake import next_snowflake_id_async
from app.models.document_status import DocumentStatus, REVIEW_PROTECTED_FIELDS
from app.core.config import settings
from app.schemas.document import (
  CreateDocumentRequest,
  QueryDocumentRequest,
  UpdateDocumentRequest,
  UploadParseRequest,
  UploadParseResponse,
)
import re
from datetime import datetime
import logging

from pymongo.errors import PyMongoError
from sqlalchemy.exc import IntegrityError
from app.parsers.file import parse_uploaded_file
from app.parsers.mineru import MineruClient
from app.repositories.document_content import DocumentContentRepository

from botocore.exceptions import BotoCoreError, ClientError
from app.storage.s3 import S3Storage
from app.parsers.upload_source import UploadSource
from collections.abc import Sequence
from app.schemas.image_asset import ImageAsset
from app.services.image_assets import (
    prepare_image_assets,
    validate_asset_references,
    load_bound_assets,
)
from dataclasses import dataclass
from app.services.image_assets import (
    render_image_assets,
    normalize_image_source,
)
from app.mq.messages import ReindexMessage
from app.mq.rabbitmq import RabbitMQ, RabbitMQError
from app.mq.document_pipeline_publisher import DocumentPipelinePublisher
from app.pipeline.search_document import build_search_document
from app.schemas.document import DocumentResponse, PublishDocumentResponse

logger = logging.getLogger(__name__)
from app.core.security import Principal
from fastapi import HTTPException
from app.services.document_access import assert_readable, assert_writable, stamp_update, visibility_filter
from app.services.team_access import validate_binding
from app.services.collaboration import pending_guard, category_lock, validate_category


class InvalidDocumentPublishError(ValueError):
    """状态或空白正文不满足当前发布条件。"""


class DocumentContentIntegrityError(RuntimeError):
    """已保存正文与文档关联不符，或正文字段类型损坏。"""


async def publish_document(
    db: AsyncSession,
    repository: DocumentContentRepository,
    storage: S3Storage,
    rabbitmq: RabbitMQ,
    document_id: int,
    *,
    require_approval: bool | None = None,
    actor: Principal | None = None,
) -> PublishDocumentResponse | None:
    """检查正文并提交发布状态，提交成功后投递索引任务。

    返回 None 表示文档不存在或已删除。
    默认草稿/发布/归档进入待审；免审直接发布并生成新任务 ID。
    Mongo/图片校验在 PG 提交前完成；不修改 Mongo 正文或版本。
    MQ 未确认时保留已发布状态，返回 unconfirmed，不自动重发。
    """
    require_approval = settings.document_require_approval if require_approval is None else require_approval
    if require_approval:
        # 局部导入避免审核服务复用发布帮助函数时形成循环依赖。
        from app.services.document_review import submit_document_review
        return await submit_document_review(db, repository, storage, rabbitmq, document_id, actor=actor)
    async with db.begin():
        statement = (
            select(Document)
            .where(Document.id == document_id, Document.deleted.is_(False))
            .with_for_update()
        )
        doc = (await db.scalars(statement)).one_or_none()
        if doc is None:
            return None
        assert_writable(doc, actor)
        if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db, doc.id)
        stamp_update(doc, actor)
        if doc.status not in (DocumentStatus.Draft, DocumentStatus.Published, DocumentStatus.Archived):
            raise InvalidDocumentPublishError("当前文档状态不允许发布")
        source, rendered, _ = await load_publish_source(repository, storage, doc)
        doc.status = DocumentStatus.Published
        doc.publish_time = func.now()
        # flush 执行 SQL；事务在 begin 正常退出时才提交。
        await db.flush()
        await db.refresh(doc)
        search_document = build_search_document(doc, source)
        response = publication_response(doc, source, rendered)

    # 到这里 PG 已提交；投递故障不能再由上述事务回滚。
    return await deliver_publication(rabbitmq, response, search_document)


async def load_publish_source(repository: DocumentContentRepository, storage: S3Storage | None,
                              doc: Document) -> tuple[str, str, int]:
    """在状态变化前验证正文/关联/版本/图片；不改 Mongo 或其版本。"""
    body = await repository.get_by_content_id(doc.content_id)
    if body is None:
        raise DocumentContentNotFoundError("正文不存在，无法发布或提审")
    if body.get("documentId") != str(doc.id):
        raise DocumentContentIntegrityError("正文关联与文档不一致")
    source, version = body.get("content"), body.get("version")
    if not isinstance(source, str):
        raise DocumentContentIntegrityError("已保存正文字段类型无效")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise DocumentContentIntegrityError("已保存正文版本无效")
    if not source.strip():
        raise InvalidDocumentPublishError("空白正文不能发布或提审")
    assets = load_bound_assets(body, doc.id)
    rendered = source if storage is None else await render_image_assets(source, assets, storage)
    return source, rendered, version


def publication_response(doc: Document, source: str = "", rendered: str | None = None) -> PublishDocumentResponse:
    """先构造无任务的响应；真正发送时才生成任务 UUID 和确认结果。"""
    result = PublishDocumentResponse(**DocumentResponse.model_validate(doc).model_dump())
    result.source_content = source
    result.content = source if rendered is None else rendered
    return result


async def deliver_publication(rabbitmq, response: PublishDocumentResponse, search_document) -> PublishDocumentResponse:
    """仅供 PG 提交后的发布路径；独立确认，不自动恢复或假称索引完成。"""
    task = ReindexMessage(document_ids=[str(response.id)])
    rag_result, search_result, kg_result = await DocumentPipelinePublisher(rabbitmq).after_publish(task, search_document)
    response.index_task_id = rag_result.task_id
    response.index_task_status = rag_result.status
    response.index_task_error = rag_result.error
    response.search_task_id = search_result.task_id
    response.search_task_status = search_result.status
    response.search_task_error = search_result.error
    response.kg_task_id = kg_result.task_id
    response.kg_task_status = kg_result.status
    response.kg_task_error = kg_result.error
    if rag_result.error or search_result.error or kg_result.error:
        logger.warning(
            "Index delivery unconfirmed after publish: document_id=%s rag=%s search=%s kg=%s",
            response.id, rag_result.status, search_result.status, kg_result.status,
        )
    return response


async def cleanup_document_indexes(rabbitmq: RabbitMQ, document_id: int) -> dict[str, dict[str, str | None]]:
    """状态提交失效后才发三路清理；清理 UUID 与建索引 UUID 分开表示。"""
    results = await DocumentPipelinePublisher(rabbitmq).after_unpublish(str(document_id))
    return {name: {"taskId": str(result.task_id), "status": result.status, "error": result.error}
            for name, result in zip(("rag", "search", "kg"), results)}


async def change_published_status(db: AsyncSession, rabbitmq: RabbitMQ, document_id: int,
                                 target: DocumentStatus, *, actor: Principal | None = None) -> PublishDocumentResponse | None:
    """归档/下架仅接受 Published；锁行提交后清理，Mongo 正文保持。"""
    if target not in (DocumentStatus.Draft, DocumentStatus.Archived):
        raise InvalidDocumentPublishError("非法的下架目标状态")
    async with db.begin():
        doc = (await db.scalars(select(Document).where(
            Document.id == document_id, Document.deleted.is_(False)).with_for_update())).one_or_none()
        if doc is None:
            return None
        assert_writable(doc, actor)
        if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db, doc.id)
        stamp_update(doc, actor)
        if doc.status != DocumentStatus.Published:
            raise InvalidDocumentPublishError("只有已发布文档可以归档或下架编辑")
        doc.status = target
        await db.flush()
        await db.refresh(doc)
        response = publication_response(doc)
    response.cleanup_tasks = await cleanup_document_indexes(rabbitmq, document_id)
    return response

async def save_document_metadata(
    db: AsyncSession,
    doc: Document,
    *, actor: Principal | None = None,
) -> Document:
    """在独立的 PG 事务中保存准备好的新文档元数据。"""
    async with db.begin():
        await validate_binding(db, actor, doc.team_id, lock=True)
        db.add(doc)
    return doc

def build_document_metadata(
    payload: CreateDocumentRequest,
    content_id: str,
    *,
    document_id: int,
) -> Document:
    """组装待保存的 PostgreSQL 元数据对象。

    这个函数只做内存对象转换：
    - 不生成 ID；
    - 不访问 Mongo；
    - 不访问 PostgreSQL；
    - 不提交事务。

    Args:
        payload: 已通过 Pydantic 校验的创建请求。
        content_id: Mongo 正文插入后返回的 ObjectId 字符串。
        document_id: 创建流程统一生成的雪花 ID。

    Returns:
        尚未加入 Session 的 Document 对象。
    """

    status = (
        DocumentStatus.Draft
        if payload.status is None
        else payload.status
    )

    publish_time = (
        datetime.now()
        if status == DocumentStatus.Published
        else None
    )

    is_public = (
        False
        if payload.is_public is None
        else payload.is_public
    )

    create_by = None if payload.create_by is None else int(payload.create_by)

    return Document(
        id=document_id,
        title=payload.title,       # 从 payload 取得标题
        content_id=content_id,  # 使用本函数接收的 content_id
        status=status,
        summary=payload.summary,
        cover_image=payload.cover_image,
        tags=payload.tags,
        remark=payload.remark,
        is_public=is_public,
        category_id=(
            None if payload.category_id is None else int(payload.category_id)
        ),
        team_id=(
            None if payload.team_id is None else int(payload.team_id)
        ),
        author_id=(
            None if payload.author_id is None else int(payload.author_id)
        ),
        create_by=create_by,
        update_by=create_by,
        word_count=_count_words(payload.content),
        publish_time=publish_time,
    )

def _count_words(content: str) -> int:
    cjk_chars = re.findall(r"[\u4e00-\u9fff]", content)
    remaining = re.sub(r"[\u4e00-\u9fff]", " ", content)

    return len(cjk_chars) + len(remaining.split())  # 汉字数量 + 剩余非空白片段数量

async def get_document_metadata(
    db: AsyncSession,
    document_id: int,
) -> Document | None:
    """根据文档 ID 获取文档元数据。"""
    doc = await db.get(Document, document_id)

    if doc is None or doc.deleted:
        return None

    return doc

async def list_document_metadata(
    db: AsyncSession,
    query: QueryDocumentRequest,
    *, actor: Principal | None = None,
) -> tuple[list[Document], int]:
    """按条件分页查询元数据。

    Args:
        db: 当前请求的数据库会话。
        query: 已通过Schema校验的分页和筛选参数。

    Returns:
        二元组：(当前页文档列表, 符合筛选条件的总数)。
    """
    # 统计总数和查询当前页必须使用同一组筛选条件。
    filters = [Document.deleted.is_(False)]
    if actor is not None:
        visible = visibility_filter(actor)
        if visible is not None:
            filters.append(visible)

    if query.title:
        filters.append(Document.title.ilike(f"%{query.title}%"))

    # 草稿状态是0，不能用if query.status判断是否提供了状态。
    if query.status is not None:
        filters.append(Document.status == query.status)

    if query.category_id is not None:
        filters.append(Document.category_id == query.category_id)

    if query.team_id is not None:
        filters.append(Document.team_id == query.team_id)

    if query.mine and actor is not None:
        filters.append(Document.author_id == actor.user_id)
    elif query.author_id is not None:
        filters.append(Document.author_id == query.author_id)

    # 一个SQL快照同时返回总数和页，空页也不丢失total。
    from sqlalchemy.orm import aliased
    from sqlalchemy import true
    available = select(Document).where(*filters).cte("visible_documents")
    total = select(func.count().label("total")).select_from(available).cte("visible_total")
    page = select(available).order_by(available.c.created_at.desc(), available.c.id.desc()).offset(
        (query.page - 1) * query.page_size).limit(query.page_size).subquery()
    record = aliased(Document, page)
    rows = (await db.execute(select(record, total.c.total).select_from(total.outerjoin(page, true()))
                            .order_by(page.c.created_at.desc(), page.c.id.desc()))).all()
    return [row[0] for row in rows if row[0] is not None], rows[0][1]

async def soft_delete_document(
    db: AsyncSession,
    repository: DocumentContentRepository,
    document_id: int,
    *,
    rabbitmq: RabbitMQ,
    actor: Principal | None = None,
) -> int | None:
    """先提交 PG 软删除、标记 Mongo，再投递三套加工数据的删除任务。

    Args:
        db: 当前请求的 PG 会话，进入时没有活动事务。
        repository: 应用生命周期中创建的共享正文仓储。
        document_id: 要软删除的文档主键。

    Returns:
        PG 不存在或已删除时返回 None。
        PG 提交成功且 Mongo 调用正常返回后，返回文档 ID。
        Mongo 无未删除正文可修改时，记录警告并返回 ID。

    Raises:
        PG 或 Mongo 操作异常继续传播；不自动恢复 PG 删除标记。
    """
    async with db.begin():
        if actor is not None:
            locked = (await db.scalars(select(Document).where(Document.id == document_id,
                      Document.deleted.is_(False)).with_for_update())).one_or_none()
            if locked is None:
                return None
            assert_writable(locked, actor)
            if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db, locked.id)
            stamp_update(locked, actor)
        statement = (
            update(Document)
            .where(
                Document.id == document_id,
                Document.deleted.is_(False),
            )
            .values(deleted=True)
            .returning(Document.id, Document.content_id)
        )
        row = (await db.execute(statement)).one_or_none()

        if row is None:
            return None

        deleted_id, content_id = row

    # 到这里 PG 已提交；此后的 Mongo 异常无法让 PG 回滚。
    try:
        try:
            changed = await repository.soft_delete(content_id)
        except Exception as exc:
            logger.error("Mongo soft delete failed after PG commit: document_id=%s error=%s",
                         deleted_id, type(exc).__name__)
            raise
    finally:
        # PG 已提交删除即已失效，Mongo 故障也尝试清索引；不掩盖其原始异常。
        try:
            await DocumentPipelinePublisher(rabbitmq).after_unpublish(str(deleted_id))
        except Exception as exc:
            logger.warning("Index cleanup delivery failed: document_id=%s error=%s",
                           deleted_id, type(exc).__name__)

    if not changed:
        # False 是未实际修改：可能已删除、缺失或关联 ID 非法。
        # 数据库连接故障会抛出异常，不会通过 False 表达。
        logger.warning(
            "Mongo soft delete changed no body: document_id=%s content_id=%s",
            deleted_id,
            content_id,
        )

    return deleted_id

class DocumentContentNotFoundError(RuntimeError):
    """PG 行存在，但没有可供更新的 Mongo 正文。"""


@dataclass
class DocumentUpdateResult:
    """保存结果与独立投递结果；展示签名仍由路由在提交后生成。"""

    document: Document
    source_content: str
    publication: PublishDocumentResponse | None = None
    cleanup_tasks: dict[str, dict[str, str | None]] | None = None

async def _update_document_legacy(
    db: AsyncSession,
    repository: DocumentContentRepository,
    document_id: int,
    payload: UpdateDocumentRequest,
    *,
    storage: S3Storage | None = None,
    rabbitmq: RabbitMQ | None = None,
    require_approval: bool | None = None,
    actor: Principal | None = None,
) -> DocumentUpdateResult | None:
    """编排局部更新，PG 提交成功后返回元数据和正文。

    Args:
        db: 当前请求的 PG 会话，进入时没有活动事务。
        repository: 应用 lifespan 创建的共享正文仓储。
        document_id: 要修改的文档主键。
        payload: 已经通过 Schema 校验的 PATCH 请求。

    Returns:
        PG 不存在或已删除时返回 None，否则返回保存与投递分开的 DocumentUpdateResult。

    Raises:
        DocumentContentNotFoundError: 请求更新正文或摘要，但关联正文不存在。
        其他数据库异常继续传播；不自动删除或恢复已有正文。
    """
    require_approval = settings.document_require_approval if require_approval is None else require_approval
    protected = bool(payload.model_fields_set & REVIEW_PROTECTED_FIELDS)
    changes = payload.model_dump(exclude_unset=True)
    # content 不属于 PG 列，先取出，避免进入通用 setattr。
    content = changes.pop("content", None)
    for name in ("category_id", "team_id", "author_id", "update_by"):
        if name in changes and changes[name] is not None:
            changes[name] = int(changes[name])

    content_id: str | None = None
    mongo_write_attempted = False
    search_document = None
    publication = None
    needs_cleanup = False
    try:
        async with db.begin():
            if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True:
                await category_lock(db)
                if "category_id" in changes: await validate_category(db, changes["category_id"])
            statement = (
                select(Document)
                .where(
                    Document.id == document_id,
                    Document.deleted.is_(False),
                )
                .with_for_update()
            )
            doc = (await db.scalars(statement)).one_or_none()
            if doc is None:
                return None
            assert_writable(doc, actor)
            if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db, doc.id)

            if doc.status not in tuple(DocumentStatus):
                raise InvalidDocumentPublishError("当前文档状态不允许修改")
            if doc.status == DocumentStatus.PendingReview and protected:
                raise InvalidDocumentPublishError("待审稿不能修改正文或影响索引的字段")
            # 不允许 PATCH 同时下架并写正文：Mongo 成功/PG 失败会留下 Published 新稿。
            if doc.status == DocumentStatus.Published and protected and require_approval:
                raise InvalidDocumentPublishError("请先调用 save-draft 下架，再修改已发布稿")
            target = changes.get("status", doc.status)
            if target != doc.status:
                if not (doc.status == DocumentStatus.Published and target == DocumentStatus.Draft):
                    raise InvalidDocumentPublishError("请使用发布、归档、下架或审核接口改变状态")
                if protected:
                    raise InvalidDocumentPublishError("请先单独下架，再修改内容")
                needs_cleanup = True
            if rabbitmq is None and (needs_cleanup or (doc.status == DocumentStatus.Published and protected)):
                raise RuntimeError("改变已发布稿前必须提供索引投递依赖")
            if doc.status == DocumentStatus.Published and content is not None and not content.strip():
                raise InvalidDocumentPublishError("空白正文不能保持发布状态")
            if "team_id" in changes and changes["team_id"] != doc.team_id:
                await validate_binding(db, actor, changes["team_id"], lock=True)

            # 保存普通字符串供异常日志使用，不在回滚后再读取 ORM 属性。
            content_id = doc.content_id
            if content is not None:
                if (
                    storage is not None
                    or "asset:" in content.lower()
                ):
                    previous = await repository.get_by_content_id(
                        content_id,
                    )
                    if previous is None:
                        raise DocumentContentNotFoundError(
                            "Document content not found"
                        )

                    assets = load_bound_assets(
                        previous, document_id,
                    )
                    if storage is not None:
                        content = normalize_image_source(
                            content, assets, storage,
                        )

                    validate_asset_references(
                        content, assets,
                    )

                mongo_write_attempted = True
                summary = changes.get("summary")

                # 仅省略摘要或明确传 null 时，自动生成正文预览。
                # 空字符串是用户明确提供的值，需要保留。
                preview = (
                    summary
                    if summary is not None
                    else _build_content_summary(content)
                )

                body = await repository.update(
                    content_id,
                    content=content,
                    content_summary=preview,
                )
            elif "summary" in changes:
                mongo_write_attempted = True
                summary = changes["summary"]

                # 请求中的 null 表示清空；
                # 仓储中的 None 表示不修改，因此转换成空字符串。
                body = await repository.update(
                    content_id,
                    content_summary="" if summary is None else summary,
                )
            else:
                body = await repository.get_by_content_id(content_id)

            if (content is not None or "summary" in changes) and body is None:
                raise DocumentContentNotFoundError("Document content not found")

            if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True and any(getattr(doc,k)!=v for k,v in changes.items() if k in ('is_public','team_id','author_id')):
                from app.models.collaboration import DocumentShare
                await db.execute(update(DocumentShare).where(DocumentShare.document_id==document_id).values(revoked=True))
            for name, value in changes.items():
                setattr(doc, name, value)
            stamp_update(doc, actor)

            if content is not None:
                doc.word_count = _count_words(content)
                # 新旧正文即使字数相同，也产生 PG UPDATE。
                doc.updated_at = func.now()

            if doc.status == DocumentStatus.Published and protected:
                # 免审更稿也产生新发布代，旧正文/图不能凭同ID继续被查询。
                doc.publish_time = func.now()

            await db.flush()
            await db.refresh(doc)
            response_content = "" if body is None else body["content"]
            if doc.status == DocumentStatus.Published and protected:
                source, _, _ = await load_publish_source(repository, None, doc)
                search_document = build_search_document(doc, source)
                publication = publication_response(doc, source)

        # 提交发生在 begin 正常退出时，成功返回放在它的外面。
        result = DocumentUpdateResult(doc, response_content)
        if needs_cleanup:
            if rabbitmq is None:
                raise RuntimeError("下架后的索引清理需要 MQ")
            result.cleanup_tasks = await cleanup_document_indexes(rabbitmq, document_id)
        if publication is not None:
            if rabbitmq is None:
                raise RuntimeError("免审更稿后的索引投递需要 MQ")
            result.publication = await deliver_publication(rabbitmq, publication, search_document)
        return result

    except (DocumentContentNotFoundError, InvalidDocumentPublishError, HTTPException):
        raise
    except Exception as exc:
        logger.error(
            "Document update failed: document_id=%s content_id=%s "
            "mongo_write_attempted=%s error=%s; verify both stores before retry",
            document_id, content_id, mongo_write_attempted, type(exc).__name__,
        )
        raise

def _build_content_summary(
    content: str,
    max_length: int = 200,
) -> str:
    """生成 Mongo 使用的正文预览。

    连续空白会压缩为一个空格。
    正文超过 max_length 个字符时，截取前 max_length 个字符并追加 "...".

    注意：这只生成 Mongo 的 contentSummary，
    PostgreSQL 的 summary 仍然保留请求中的原始值。
    """
    normalized = " ".join(content.split())

    if len(normalized) <= max_length:
        return normalized

    return normalized[:max_length] + "..."

async def _compensate_created_content(
    repository: DocumentContentRepository,
    *,
    document_id: int,
    content_id: str,
) -> None:
    """尝试清理本次创建留下的 Mongo 正文。

    补偿失败时只记录日志，不覆盖原始创建异常。
    """
    try:
        removed = await repository.delete_created(
            content_id=content_id,
            document_id=document_id,
        )

        if not removed:
            logger.warning(
                "Create compensation matched no body: "
                "document_id=%s content_id=%s",
                document_id,
                content_id,
            )
    except Exception:
        logger.exception(
            "Create compensation failed: "
            "document_id=%s content_id=%s",
            document_id,
            content_id,
        )

async def _create_document_legacy(
    db: AsyncSession,
    repository: DocumentContentRepository,
    payload: CreateDocumentRequest,
    *,
    image_assets: Sequence[ImageAsset] = (),
    storage: S3Storage | None = None,
    require_approval: bool | None = None,
    actor: Principal | None = None,
) -> Document:
    """按 Mongo → PostgreSQL 顺序创建完整文档。

    正常流程：
    1. 生成一次 Snowflake ID；
    2. 写入 Mongo 正文；
    3. 取得 Mongo ObjectId；
    4. 用同一个 document_id 和 content_id 组装 PG 元数据；
    5. PG 事务提交成功后返回。

    注意：
        PostgreSQL 和 MongoDB 不共享一个原子事务。
        这里的补偿只能减少脏数据，不能等同于分布式事务。
    """
    require_approval = settings.document_require_approval if require_approval is None else require_approval
    if actor is not None and payload.team_id is not None:
        async with db.begin():
            await validate_binding(db, actor, payload.team_id)
    if payload.status not in (None, DocumentStatus.Draft, DocumentStatus.Published):
        raise InvalidDocumentPublishError("创建时仅允许草稿或已发布状态")
    if payload.status == DocumentStatus.Published:
        if require_approval:
            raise InvalidDocumentPublishError("开启审核时先创建草稿，再提交审核")
        if not payload.content.strip():
            raise InvalidDocumentPublishError("空白正文不能发布")
    if storage is not None:
        canonical = normalize_image_source(
            payload.content, image_assets, storage,
        )
        payload = CreateDocumentRequest.model_validate(
            {**payload.model_dump(), "content": canonical}
        )

    validate_asset_references(
        payload.content, image_assets,
    )
    # 这个 ID 会同时进入 PG.id 和 Mongo.documentId。
    document_id = await next_snowflake_id_async()

    # summary 显式传空字符串时要保留空字符串；
    # 只有 None 才表示“请根据正文自动生成预览”。
    content_summary = (
        payload.summary
        if payload.summary is not None
        else _build_content_summary(payload.content)
    )

    try:
        # Mongo create 返回正文记录的 ObjectId 字符串。
        content_id = await repository.create(
            document_id=document_id,
            content=payload.content,
            content_summary=content_summary,
            **(
                {"image_assets": image_assets}
                if image_assets else {}
            ),
        )
    except PyMongoError:
        logger.exception(
            "Mongo create failed: document_id=%s",
            document_id,
        )
        raise

    try:
        # 这里不再生成新 ID，而是复用同一个 document_id。
        doc = build_document_metadata(
            payload,
            content_id,
            document_id=document_id,
        )
        if actor is not None:
            doc.author_id = doc.create_by = doc.update_by = actor.user_id
    except Exception:
        # Mongo 已成功、PG 尚未调用；此时可以补偿删除 Mongo 正文。
        await _compensate_created_content(
            repository,
            document_id=document_id,
            content_id=content_id,
        )
        raise

    try:
        # save_document_metadata 内部会开启并提交 PG 事务。
        return await save_document_metadata(db, doc, actor=actor) if actor is not None else await save_document_metadata(db, doc)

    except (IntegrityError, HTTPException):
        # 例如 PG 的 id/content_id 唯一约束明确拒绝写入。
        # 这类错误可以尝试删除刚才写入的 Mongo 正文。
        await _compensate_created_content(
            repository,
            document_id=document_id,
            content_id=content_id,
        )
        raise

    except Exception:
        # 连接断开、提交响应丢失等情况，不能确定 PG 是否已经提交。
        # 此时不盲目删除 Mongo 正文，保留关联 ID供排查。
        logger.exception(
            "PG save outcome uncertain; body retained: "
            "document_id=%s content_id=%s",
            document_id,
            content_id,
        )
        raise

@dataclass
class DocumentPresentation:
    """同一次读取取得的元数据、源正文和展示正文。"""

    document: Document
    source_content: str
    content: str


async def get_document_detail(
    db: AsyncSession,
    repository: DocumentContentRepository,
    document_id: int,
    storage: S3Storage,
    *, actor: Principal | None = None,
) -> DocumentPresentation | None:
    """读取并生成展示签名，不修改正文、统计或版本。"""
    doc = await get_document_metadata(db, document_id)
    if doc is None:
        return None
    assert_readable(doc, actor)
    if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db, doc.id)
    from app.services.query_scope import source_key
    before = source_key(doc)

    body = await repository.get_by_content_id(doc.content_id)
    if body is None:
        await db.refresh(doc)
        if doc.deleted or source_key(doc) != before:
            raise HTTPException(409, "读取期间文档范围或发布状态改变，请刷新")
        assert_readable(doc, actor)
        return DocumentPresentation(doc, "", "")

    source = body.get("content", "")
    assets = load_bound_assets(body, document_id)
    rendered = await render_image_assets(
        source, assets, storage,
    )

    # 可见性现在可在线修改；正文/签名等待后重新取PG，不能沿起点公开状态回包。
    await db.refresh(doc)
    if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True: await pending_guard(db,doc.id)
    if doc.deleted or source_key(doc) != before:
        raise HTTPException(409, "读取期间文档范围或发布状态改变，请刷新")
    assert_readable(doc, actor)

    return DocumentPresentation(doc, source, rendered)

class ObjectStorageUnavailableError(RuntimeError):
    """原文件上传或签名阶段遇到对象存储相关故障。"""

async def upload_file_document(
    db: AsyncSession,
    repository: DocumentContentRepository,
    storage: S3Storage,
    mineru: MineruClient,
    payload: UploadParseRequest,
    data: bytes | UploadSource,
    *, actor: Principal | None = None,
) -> UploadParseResponse:
    """保存图片及原文件，再创建源正文和元数据。

    图片预检或上传失败不创建文档。
    数据库失败保留对象供核查。
    """
    if actor is not None and payload.team_id is not None:
        async with db.begin():
            await validate_binding(db, actor, payload.team_id)
    parsed = await parse_uploaded_file(
        payload.file.filename, data, mineru,
    )
    create_payload = CreateDocumentRequest(
        title=parsed.title,
        content=parsed.content,
        status=DocumentStatus.Draft,
        **payload.model_dump(exclude={"file"}),
    )

    key: str | None = None
    image_assets = ()

    try:
        prepared = await prepare_image_assets(
            parsed.content, parsed.images, storage,
        )
        image_assets = prepared.assets

        create_payload = CreateDocumentRequest.model_validate(
            {
                **create_payload.model_dump(),
                "content": prepared.content,
            }
        )

        key = await storage.upload_bytes(
            data,
            filename=payload.file.filename or "",
            content_type=parsed.content_type,
        )
        file_url = await storage.create_download_url(key)

    except (BotoCoreError, ClientError) as exc:
        logger.exception(
            "Object storage stage failed: "
            "bucket=%s original_key=%s",
            storage.bucket,
            key,
        )
        raise ObjectStorageUnavailableError(
            "Object storage is unavailable"
        ) from exc

    try:
        kwargs = (
            {"image_assets": image_assets}
            if image_assets else {}
        )
        doc = await create_document(
            db, repository, create_payload, storage=storage, actor=actor, **kwargs,
        )
    except Exception:
        logger.exception(
            "Document creation failed; objects retained: "
            "bucket=%s original_key=%s image_keys=%s",
            storage.bucket,
            key,
            [asset.key for asset in image_assets],
        )
        raise

    return UploadParseResponse(
        document_id=doc.id,
        title=doc.title,
        file_size=parsed.file_size,
        file_extension=parsed.extension,
        content_length=len(create_payload.content),
        content_preview=create_payload.content[:200],
        file_url=file_url,
    )


async def create_document(db, repository, payload, *, image_assets=(), storage=None, require_approval=None, actor=None):
    """真实PG调用走V21持久意图；内部内存替身保持原业务单元测试入口。"""
    if not (isinstance(db, AsyncSession) and db.info.get("document_revisions") is True):
        return await _create_document_legacy(db, repository, payload, image_assets=image_assets, storage=storage, require_approval=require_approval, actor=actor)
    from app.services.document_revision import prepare_create, complete
    approval=settings.document_require_approval if require_approval is None else require_approval
    op=await prepare_create(db,repository,payload,image_assets,storage,actor,approval)
    return await complete(db,repository,op.id,actor=actor)


async def update_document(db, repository, document_id, payload, *, storage=None, rabbitmq=None, require_approval=None, actor=None, revision_assets=None):
    """正文更改采用CAS和持久历史；普通元数据沿原流程。"""
    if not (isinstance(db, AsyncSession) and db.info.get("document_revisions") is True) or 'content' not in payload.model_fields_set:
        return await _update_document_legacy(db,repository,document_id,payload,storage=storage,rabbitmq=rabbitmq,require_approval=require_approval,actor=actor)
    from app.services.document_revision import prepare_update, complete
    approval=settings.document_require_approval if require_approval is None else require_approval
    op=await prepare_update(db,repository,document_id,payload,storage,actor,approval,revision_assets,has_pipeline=rabbitmq is not None)
    if op is None:return None
    doc=await complete(db,repository,op.id,actor=actor)
    result=DocumentUpdateResult(doc,op.payload['content'])
    if doc.status==DocumentStatus.Published:
        if rabbitmq is None:raise RuntimeError('已发布稿需要索引投递依赖')
        source,rendered,_=await load_publish_source(repository,storage,doc)
        result.publication=await deliver_publication(rabbitmq,publication_response(doc,source,rendered),build_search_document(doc,source))
    return result
