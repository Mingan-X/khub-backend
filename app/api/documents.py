from fastapi import (
  APIRouter,
  Depends,
  HTTPException,
  Path,
  Query,
  Form,
  Request,
)
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Annotated
from app.core.db import get_db
from app.schemas.document import (
  DocumentListResponse,
  DocumentResponse,
  QueryDocumentRequest,
  DeleteDocumentResponse,
  UpdateDocumentRequest,
  UploadParseRequest,
  UploadParseResponse,
)
from app.services.document import (
  get_document_metadata,
  list_document_metadata,
  soft_delete_document,
  DocumentContentNotFoundError,
  update_document as update_document_service,
  create_document,
  get_document_detail,
  upload_file_document,
)
from app.core.mongo import get_document_content_repository
from app.repositories.document_content import DocumentContentRepository
from app.schemas.document import CreateDocumentRequest
from app.services.team_access import team_availability
from app.services.visibility import VISIBILITY_FIELDS
from app.core.storage import get_object_storage
from app.storage.s3 import S3Storage
from app.services.document import ObjectStorageUnavailableError
from app.core.mineru import get_mineru_client
from app.parsers.file import FileParseError
from app.parsers.mineru import MineruClient, MineruError
from app.services.image_assets import ImageAssetError
from fastapi import Response
from pathlib import PurePosixPath
from app.parsers.upload_source import UploadSource, CLOUD_FILE_BYTES, TEXT_FILE_BYTES
import asyncio
from app.services.image_assets import (
    ImageAssetBindingError,
    ImageSigningError,
    load_bound_assets,
    render_image_assets,
)
from pymongo.errors import PyMongoError
from app.core.rabbitmq import get_rabbitmq
from app.mq.rabbitmq import RabbitMQ
from app.schemas.document import PublishDocumentResponse
from app.services.document import (
    publish_document,
    InvalidDocumentPublishError,
    DocumentContentIntegrityError,
    change_published_status,
    publication_response,
)
from app.core.config import settings
from app.models.document_status import DocumentStatus
from app.models.document_review import ReviewResult
from app.schemas.review import (
    QueryReviewTasksRequest, ReviewDecisionRequest, RejectReviewRequest,
    ReviewResponse, ReviewListResponse,
)
from app.services.document_review import (
    ReviewConflictError, submit_document_review, decide_document_review,
    list_review_tasks, pending_review_count, current_document_review, document_review_history,
)
from contextlib import contextmanager

from app.api.auth import get_current_user, reviewer_user, require_permissions
from app.core.security import Principal
from app.models.document import Document
from app.services.document_access import assert_readable
from app.schemas.document_body import (CreateDocumentBody, UpdateDocumentBody, UploadDocumentBody,
                                       ReviewDecisionBody, RejectReviewBody)

router = APIRouter(prefix="/documents", tags=["documents"], dependencies=[Depends(get_current_user)])

MAX_UPLOAD_BYTES = CLOUD_FILE_BYTES
# 每进程一个实际解析/保存流程；FastAPI已解析的临时文件仍由请求负责释放。
_upload_slot = asyncio.Lock()


async def require_document_read(db, document_id, actor):
    """审核历史可保留软删流水，但仍先验证当前用户的对象读取权限。"""
    doc = await db.get(Document, document_id)
    if doc is None:
        raise HTTPException(404, "Document not found")
    assert_readable(doc, actor)


def get_document_require_approval() -> bool:
    """请求使用已加载配置；测试可覆盖依赖，不改全局或本机 .env。"""
    return settings.document_require_approval


@contextmanager
def document_write_errors():
    """统一新增写接口的业务错误；不输出驱动错误或秘密。"""
    try:
        yield
    except ReviewConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    except InvalidDocumentPublishError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    except DocumentContentNotFoundError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    except (DocumentContentIntegrityError, ImageAssetBindingError):
        raise HTTPException(status_code=500, detail="已保存正文或图片绑定不可用于发布") from None
    except ImageSigningError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
    except PyMongoError:
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from None


def found_document(result):
    """文档或审核任务不存在时统一 404。"""
    if result is None:
        raise HTTPException(status_code=404, detail="Document or review not found")
    return result


@router.get("/reviews/tasks", response_model=ReviewListResponse, dependencies=[Depends(require_permissions("document:review"))])
async def review_tasks(query: Annotated[QueryReviewTasksRequest, Query()], actor: Principal = Depends(reviewer_user), db: AsyncSession = Depends(get_db)):
    """审核工作台：默认有效待办，历史按 approved/rejected 筛选。"""
    items, total = await list_review_tasks(db, query)
    return ReviewListResponse(items=[ReviewResponse.model_validate(item) for item in items],
                              total=total, page=query.page, page_size=query.page_size)


@router.get("/reviews/tasks/pending-count", response_model=int, dependencies=[Depends(require_permissions("document:review"))])
async def review_pending_count(actor: Principal = Depends(reviewer_user), db: AsyncSession = Depends(get_db)):
    """只统计未删除且仍待审的任务。"""
    return await pending_review_count(db)


@router.get("/{document_id}/reviews/current", response_model=ReviewResponse | None, dependencies=[Depends(require_permissions("document:list", "document:review"))])
async def review_current(document_id: int = Path(gt=0, le=2**63 - 1), actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """当前有效审核或 null；不从已删除流水制造待办。"""
    await require_document_read(db, document_id, actor)
    return await current_document_review(db, document_id)


@router.get("/{document_id}/reviews/history", response_model=list[ReviewResponse], dependencies=[Depends(require_permissions("document:list", "document:review"))])
async def review_history(document_id: int = Path(gt=0, le=2**63 - 1), actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """历史包括软删除文档的未结案流水。"""
    await require_document_read(db, document_id, actor)
    return await document_review_history(db, document_id)


@router.post("/{document_id}/reviews/submit", response_model=PublishDocumentResponse, dependencies=[Depends(require_permissions("document:edit"))])
async def review_submit(http_response: Response, document_id: int = Path(gt=0, le=2**63 - 1),
                        actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
                        repository: DocumentContentRepository = Depends(get_document_content_repository),
                        storage: S3Storage = Depends(get_object_storage), rabbitmq: RabbitMQ = Depends(get_rabbitmq)):
    """显式提审不受免审开关跳过；未投递建索引任务时其字段为 null。"""
    with document_write_errors():
        result = found_document(await submit_document_review(db, repository, storage, rabbitmq, document_id, actor=actor))
    http_response.headers["Cache-Control"] = "private, no-store"
    return result


@router.post("/reviews/tasks/{task_id}/approve", response_model=PublishDocumentResponse, dependencies=[Depends(require_permissions("document:review"))])
async def review_approve(http_response: Response, payload: ReviewDecisionBody,
                         task_id: int = Path(gt=0, le=2**63 - 1), actor: Principal = Depends(reviewer_user), db: AsyncSession = Depends(get_db),
                         repository: DocumentContentRepository = Depends(get_document_content_repository),
                         storage: S3Storage = Depends(get_object_storage), rabbitmq: RabbitMQ = Depends(get_rabbitmq)):
    """原子批准后分别报告三路确认；审核员身份来自当前登录者。"""
    with document_write_errors():
        result = found_document(await decide_document_review(db, repository, storage, rabbitmq,
                                                             task_id, payload, ReviewResult.Approved, actor=actor))
    http_response.headers["Cache-Control"] = "private, no-store"
    return result


@router.post("/reviews/tasks/{task_id}/reject", response_model=PublishDocumentResponse, dependencies=[Depends(require_permissions("document:review"))])
async def review_reject(payload: RejectReviewBody, task_id: int = Path(gt=0, le=2**63 - 1),
                        actor: Principal = Depends(reviewer_user), db: AsyncSession = Depends(get_db),
                        repository: DocumentContentRepository = Depends(get_document_content_repository),
                        storage: S3Storage = Depends(get_object_storage), rabbitmq: RabbitMQ = Depends(get_rabbitmq)):
    """驳回意见由 schema 校验非空；不发建索引任务。"""
    with document_write_errors():
        return found_document(await decide_document_review(db, repository, storage, rabbitmq,
                                                            task_id, payload, ReviewResult.Rejected, actor=actor))


@router.put("/{document_id}/archive", response_model=PublishDocumentResponse, dependencies=[Depends(require_permissions("document:edit"))])
async def archive_document(document_id: int = Path(gt=0, le=2**63 - 1), actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
                           rabbitmq: RabbitMQ = Depends(get_rabbitmq)):
    """Published→Archived；保留源文，提交后清理三路。"""
    with document_write_errors():
        return found_document(await change_published_status(db, rabbitmq, document_id, DocumentStatus.Archived, actor=actor))


@router.put("/{document_id}/save-draft", response_model=PublishDocumentResponse, dependencies=[Depends(require_permissions("document:edit"))])
async def save_draft_document(document_id: int = Path(gt=0, le=2**63 - 1), actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
                              rabbitmq: RabbitMQ = Depends(get_rabbitmq)):
    """Published→Draft，作为修改已发布稿的独立前置步骤。"""
    with document_write_errors():
        return found_document(await change_published_status(db, rabbitmq, document_id, DocumentStatus.Draft, actor=actor))


@router.put("/{document_id}/publish", response_model=PublishDocumentResponse, dependencies=[Depends(require_permissions("document:edit"))])
async def publish_document_endpoint(
    http_response: Response,
    document_id: int = Path(gt=0, le=2**63 - 1),
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
    repository: DocumentContentRepository = Depends(get_document_content_repository),
    storage: S3Storage = Depends(get_object_storage),
    rabbitmq: RabbitMQ = Depends(get_rabbitmq),
    require_approval: bool = Depends(get_document_require_approval),
) -> PublishDocumentResponse:
    """发布草稿或重新发布；200包含状态提交与任务投递确认结果。"""
    try:
        result = await publish_document(db, repository, storage, rabbitmq, document_id,
                                        require_approval=require_approval, actor=actor)
    except ReviewConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    except InvalidDocumentPublishError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    except DocumentContentNotFoundError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    except (DocumentContentIntegrityError, ImageAssetBindingError):
        raise HTTPException(status_code=500, detail="已保存正文或图片绑定不可用于发布") from None
    except ImageSigningError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
    except PyMongoError:
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from None
    if result is None:
        raise HTTPException(status_code=404, detail="Document not found")
    http_response.headers["Cache-Control"] = "private, no-store"
    return result

@router.post(
    "/upload/parse",
    response_model=UploadParseResponse,
    status_code=201,
    dependencies=[Depends(require_permissions("document:create"))],
)
async def upload_and_parse_document(
    payload: Annotated[
        UploadDocumentBody,
        Form(media_type="multipart/form-data"),
    ],
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
    repository: DocumentContentRepository = Depends(
        get_document_content_repository,
    ),
    storage: S3Storage = Depends(get_object_storage),
    mineru: MineruClient = Depends(get_mineru_client),
) -> UploadParseResponse:
    """上传文本、PDF、Office或图片，解析并创建草稿。"""
    try:
        if _upload_slot.locked():
            raise HTTPException(429, "已有文件正在解析，请稍后重试", headers={"Retry-After": "5"})
        async with _upload_slot:
            data = await UploadSource.inspect(payload.file.file)
            extension = PurePosixPath((payload.file.filename or '').replace('\\', '/')).suffix.lower()
            limit = TEXT_FILE_BYTES if extension in ('.txt', '.md') else MAX_UPLOAD_BYTES
            if len(data) > limit:
                raise HTTPException(413, f"文件不能超过 {limit // (1024 * 1024)} MiB")
            return await upload_file_document(
                db, repository, storage, mineru, payload, data, actor=actor,
            )
    except (FileParseError, ImageAssetError) as exc:
        raise HTTPException(
            status_code=400, detail=str(exc),
        ) from exc
    except MineruError as exc:
        raise HTTPException(
            status_code=502, detail=str(exc),
        ) from exc
    except ObjectStorageUnavailableError as exc:
        raise HTTPException(
            status_code=503,
            detail="Object storage is unavailable",
        ) from exc
    finally:
        await payload.file.close()

@router.get("/{document_id}", response_model=DocumentResponse, dependencies=[Depends(require_permissions("document:list"))])
async def get_document(
    http_response: Response,
    request: Request,
    document_id: int = Path(gt=0, le=2**63 - 1),
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
    repository: DocumentContentRepository = Depends(
        get_document_content_repository,
    ),
    storage: S3Storage = Depends(get_object_storage),
) -> DocumentResponse:
    """返回展示正文与源正文，签名不写数据库。"""
    try:
        result = await get_document_detail(
            db, repository, document_id, storage, actor=actor,
        )
    except ImageAssetBindingError:
        raise HTTPException(
            status_code=500,
            detail="图片绑定数据不可用于展示",
        ) from None
    except ImageSigningError as exc:
        raise HTTPException(
            status_code=503, detail=str(exc),
        ) from None

    if result is None:
        raise HTTPException(
            status_code=404, detail="Document not found",
        )

    http_response.headers["Cache-Control"] = "private, no-store"

    response = DocumentResponse.model_validate(
        result.document,
    )
    from app.services.document_access import assert_readable
    from app.api.auth import bearer, get_auth_service
    credentials = await bearer(request)
    if credentials is not None:
        fresh = await get_auth_service(request).current(credentials.credentials)
        assert_readable(result.document, fresh)
    active = await team_availability(db, [result.document.team_id])
    response.team_available = None if result.document.team_id is None else result.document.team_id in active
    response.source_content = result.source_content
    response.content = result.content
    if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True:
        from app.api.collaboration import service
        flags = await service.flags(document_id, actor)
        response.liked, response.favorited = flags['liked'], flags['favorited']
        from app.models.collaboration import Category
        category = await db.get(Category,result.document.category_id) if result.document.category_id else None
        response.category_name = category.name if category and not category.deleted else None
    return response

@router.post(
    "",
    response_model=PublishDocumentResponse,
    status_code=201,
    dependencies=[Depends(require_permissions("document:create"))],
)
async def create_document_endpoint(
    payload: CreateDocumentBody,
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
    repository: DocumentContentRepository = Depends(
        get_document_content_repository,
    ),
    storage: S3Storage = Depends(get_object_storage),
    rabbitmq: RabbitMQ = Depends(get_rabbitmq),
    require_approval: bool = Depends(get_document_require_approval),
) -> PublishDocumentResponse:
    """创建文档元数据和正文。

    只有 Mongo 写入完成且 PG 事务提交成功后，
    才向客户端返回 HTTP 201。
    """
    try:
        doc = await create_document(
            db, repository, payload, storage=storage,
            require_approval=require_approval, actor=actor,
        )
    except InvalidDocumentPublishError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    except ImageAssetError as exc:
        raise HTTPException(
            status_code=400, detail=str(exc),
        ) from exc

    # 这里已经离开数据库事务。
    # 响应校验失败不能再触发数据库补偿。
    if doc.status == DocumentStatus.Published:
        with document_write_errors():
            return found_document(await publish_document(db, repository, storage, rabbitmq,
                                                         doc.id, require_approval=False, actor=actor))
    response = publication_response(doc)
    response.content = payload.content
    response.source_content = payload.content
    return response

@router.get("", response_model=DocumentListResponse, dependencies=[Depends(require_permissions("document:list"))])
async def list_documents(
    query: Annotated[QueryDocumentRequest, Query()],
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
) -> DocumentListResponse:
    """分页查询文档元数据；参数来自URL查询字符串，正文暂不读取。"""

    documents, total = await list_document_metadata(db, query, actor=actor)
    active = await team_availability(db, [doc.team_id for doc in documents])
    for doc in documents:
        doc.team_available = None if doc.team_id is None else doc.team_id in active

    if isinstance(db, AsyncSession) and db.info.get("document_revisions") is True:
        from sqlalchemy import select
        from app.models.collaboration import Category
        names = dict((await db.execute(select(Category.id,Category.name).where(Category.id.in_([doc.category_id for doc in documents if doc.category_id]),Category.deleted.is_(False)))).all())
        for doc in documents: doc.category_name = names.get(doc.category_id)
    return DocumentListResponse(
        # 沿用已有的ORM属性读取及BIGINT字符串序列化。
        items=[
            DocumentResponse.model_validate(doc)
            for doc in documents
        ],
        total=total,
        page=query.page,
        page_size=query.page_size,
    )

@router.delete("/{document_id}", response_model=DeleteDocumentResponse, dependencies=[Depends(require_permissions("document:delete"))])
async def delete_document(
    document_id: int = Path(
        gt=0,
        le=2**63 - 1,
        description="要软删除的文档主键",
    ),
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
    repository: DocumentContentRepository = Depends(
        get_document_content_repository,
    ),
    rabbitmq: RabbitMQ = Depends(get_rabbitmq),
) -> DeleteDocumentResponse:
    """标记 PG 元数据及 Mongo 正文；不存在或已删除返回 404。"""
    deleted_id = await soft_delete_document(db, repository, document_id, rabbitmq=rabbitmq, actor=actor)

    if deleted_id is None:
        raise HTTPException(status_code=404, detail="Document not found")

    return DeleteDocumentResponse(id=deleted_id)

@router.patch(
    "/{document_id}",
    response_model=PublishDocumentResponse,
    dependencies=[Depends(require_permissions("document:edit"))],
)
async def update_document(
    http_response: Response,
    payload: UpdateDocumentBody,
    request: Request,
    document_id: int = Path(gt=0, le=2**63 - 1),
    actor: Principal = Depends(get_current_user), db: AsyncSession = Depends(get_db),
    repository: DocumentContentRepository = Depends(
        get_document_content_repository,
    ),
    storage: S3Storage = Depends(get_object_storage),
    rabbitmq: RabbitMQ = Depends(get_rabbitmq),
    require_approval: bool = Depends(get_document_require_approval),
) -> PublishDocumentResponse:
    """先保存源正文，再为响应生成展示图片 URL。"""
    if payload.model_fields_set and payload.model_fields_set.issubset(VISIBILITY_FIELDS):
        doc, states = await request.app.state.visibility_service.change(document_id, payload, actor)
        response = PublishDocumentResponse.model_validate(doc)
        response.visibility_sync = states
        active = await team_availability(db, [doc.team_id])
        response.team_available = None if doc.team_id is None else doc.team_id in active
        return response
    try:
        result = await update_document_service(
            db,
            repository,
            document_id,
            payload,
            storage=storage,
            rabbitmq=rabbitmq,
            require_approval=require_approval, actor=actor,
        )
    except InvalidDocumentPublishError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    except DocumentContentIntegrityError:
        raise HTTPException(status_code=500, detail="已保存正文不可用于发布") from None
    except DocumentContentNotFoundError as exc:
        raise HTTPException(
            status_code=400,
            detail="Document content not found",
        ) from exc
    except ImageAssetError as exc:
        raise HTTPException(
            status_code=400, detail=str(exc),
        ) from exc

    if result is None:
        raise HTTPException(
            status_code=404, detail="Document not found",
        )

    doc, source = result.document, result.source_content

    # PG 已提交，后续展示失败不能补偿删除正文。
    body = await repository.get_by_content_id(
        doc.content_id,
    )
    try:
        assets = load_bound_assets(body or {}, doc.id)
        display = await render_image_assets(
            source, assets, storage,
        )
    except ImageAssetBindingError:
        raise HTTPException(
            status_code=500,
            detail="文档已保存，但图片绑定不可用于展示",
        ) from None
    except ImageSigningError:
        raise HTTPException(
            status_code=503,
            detail=(
                "文档已保存，但图片签名暂时不可用，"
                "请勿自动重发保存"
            ),
        ) from None

    http_response.headers["Cache-Control"] = "private, no-store"

    response = result.publication or publication_response(doc)
    response.cleanup_tasks = result.cleanup_tasks
    response.source_content = source
    response.content = display
    return response
