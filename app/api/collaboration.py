"""V21协作路由；匿名分享仅两个明确public入口。"""
from typing import Annotated
from fastapi import APIRouter,Depends,Request,Response,Path,Query,HTTPException
from sqlalchemy import select,func
from app.api.auth import get_current_user,require_permissions,public,admin_user
from app.core.db import SessionLocal,get_db
from app.core.mongo import get_document_content_repository
from app.core.storage import get_object_storage
from app.core.rabbitmq import get_rabbitmq
from app.core.config import settings
from app.core.permissions import has_any_permission
from app.models.collaboration import Notification,DocumentVersion
from app.schemas.collaboration import CategoryCreate,CategoryUpdate,CommentCreate,ShareCreate,ShareAccess,Broadcast
from app.services.collaboration import CollaborationService
from app.services.document_revision import versions
from app.services.document_share import ShareService

router=APIRouter(tags=['文档协作'])
Id=Annotated[int,Path(gt=0,le=2**63-1)]
Page=Annotated[int,Query(ge=1)]
Size=Annotated[int,Query(alias='pageSize',ge=1,le=100)]
service=CollaborationService(SessionLocal)


def shares(request:Request):
    return ShareService(SessionLocal,request.app.state.share_passwords,request.app.state.challenges.client,request.app.state.challenges.prefix)


@router.get('/categories/tree')
async def category_tree(actor=Depends(require_permissions('document:list','document:category:query'))):return await service.tree()


@router.post('/categories')
async def category_create(payload:CategoryCreate,actor=Depends(require_permissions('document:category'))):return await service.category_write(actor,payload)


@router.put('/categories/{ident}')
async def category_update(ident:Id,payload:CategoryUpdate,actor=Depends(require_permissions('document:category'))):return await service.category_write(actor,payload,ident)


@router.delete('/categories/{ident}')
async def category_remove(ident:Id,actor=Depends(require_permissions('document:category'))):return await service.category_write(actor,ident=ident,remove=True)


@router.post('/documents/{ident}/likes')
async def like(ident:Id,actor=Depends(require_permissions('document:list'))):return await service.toggle(ident,actor)


@router.post('/documents/{ident}/favorites')
async def favorite(ident:Id,actor=Depends(require_permissions('document:list'))):return await service.toggle(ident,actor,True)


@router.get('/favorites')
async def favorites(page:Page=1,page_size:Size=20,actor=Depends(require_permissions('document:list'))):return await service.favorites(actor,page,page_size)


@router.get('/documents/{ident}/comments')
async def comments(ident:Id,page:Page=1,page_size:Size=20,actor=Depends(require_permissions('document:list'))):return await service.comments(ident,actor,page,page_size)


@router.post('/documents/{ident}/comments')
async def comment(ident:Id,payload:CommentCreate,actor=Depends(require_permissions('document:list'))):return await service.comment_write(ident,actor,payload)


@router.delete('/documents/{ident}/comments/{comment_id}')
async def comment_remove(ident:Id,comment_id:Annotated[int,Path(gt=0,le=2**63-1)],actor=Depends(require_permissions('document:list'))):return await service.comment_write(ident,actor,comment_id=comment_id)


@router.get('/documents/{ident}/shares')
async def share_list(ident:Id,request:Request,actor=Depends(require_permissions('document:edit'))):return await shares(request).manage(ident,actor)


@router.post('/documents/{ident}/shares')
async def share_create(ident:Id,payload:ShareCreate,request:Request,actor=Depends(require_permissions('document:edit'))):return await shares(request).manage(ident,actor,payload)


@router.delete('/documents/{ident}/shares/{share_id}')
async def share_revoke(ident:Id,share_id:Annotated[int,Path(gt=0,le=2**63-1)],request:Request,actor=Depends(require_permissions('document:edit'))):return await shares(request).manage(ident,actor,revoke=share_id)


Code=Annotated[str,Path(pattern=r'^[A-Za-z0-9_-]{43}$')]


@router.get('/shares/{code}')
@public
async def share_preview(code:Code,request:Request):return await shares(request).preview(code)


@router.post('/shares/{code}/access')
@public
async def share_access(code:Code,payload:ShareAccess,request:Request,repository=Depends(get_document_content_repository),storage=Depends(get_object_storage)):
    return await shares(request).access(code,payload.password,request.client.host if request.client else 'unknown',repository,storage)


@router.get('/documents/{ident}/versions')
async def version_list(ident:Id,page:Page=1,page_size:Size=20,actor=Depends(require_permissions('document:list','document:version'))):return await versions(SessionLocal,ident,actor,page,page_size)


@router.get('/documents/{ident}/versions/{version_id}')
async def version_detail(ident:Id,version_id:Annotated[int,Path(gt=0,le=2**63-1)],actor=Depends(require_permissions('document:list','document:version')),storage=Depends(get_object_storage)):
    return await versions(SessionLocal,ident,actor,1,20,version_id,storage)


@router.post('/documents/{ident}/versions/{version_id}/restore')
async def restore(ident:Id,version_id:Annotated[int,Path(gt=0,le=2**63-1)],actor=Depends(require_permissions('document:edit')),db=Depends(get_db),repository=Depends(get_document_content_repository),storage=Depends(get_object_storage),rabbitmq=Depends(get_rabbitmq)):
    if not has_any_permission(actor,('document:version',)):raise HTTPException(403,'缺少版本权限')
    # 先验证writer；快照从服务端读取，不接受客户端构造图片绑定。
    await versions(SessionLocal,ident,actor,1,20,version_id,storage)
    async with SessionLocal() as read:
        row=await read.scalar(select(DocumentVersion).where(DocumentVersion.id==version_id,DocumentVersion.document_id==ident))
        if row is None:raise HTTPException(404,'版本不存在')
        from app.schemas.document_body import UpdateDocumentBody
        payload=UpdateDocumentBody(title=row.title,content=row.content,summary=row.summary)
        assets=row.image_assets
    from app.services.document import update_document,publication_response
    result=await update_document(db,repository,ident,payload,storage=storage,rabbitmq=rabbitmq,actor=actor,revision_assets=assets)
    if result is None:raise HTTPException(404,'文档不存在')
    return publication_response(result.document,result.source_content)


@router.get('/notifications')
async def notifications(page:Page=1,page_size:Size=20,actor=Depends(get_current_user)):return await service.notifications(actor,page,page_size)


@router.get('/notifications/unread-count')
async def unread(actor=Depends(get_current_user)):
    async with SessionLocal() as db:return {'count':await db.scalar(select(func.count()).select_from(Notification).where(Notification.user_id==actor.user_id,Notification.is_read.is_(False)))}


@router.post('/notifications/read-all')
async def read_all(actor=Depends(get_current_user)):return await service.mark_read(actor)


@router.post('/notifications/broadcast')
async def broadcast(payload:Broadcast,actor=Depends(admin_user)):return await service.broadcast(actor,payload)


@router.post('/notifications/{ident}/read')
async def read_one(ident:Id,actor=Depends(get_current_user)):return await service.mark_read(actor,ident)
