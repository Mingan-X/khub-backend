"""分类与互动：同PG事务保证关系/计数，通知在提交后best-effort。"""
import logging
from sqlalchemy import select, func, update, text, exists
from fastapi import HTTPException
from app.models.document import Document
from app.models.auth import User
from app.models.collaboration import Category, Comment, DocumentLike, DocumentFavorite, Notification, RevisionOperation
from app.core.snowflake import next_snowflake_id_async
from app.core.permissions import has_any_permission
from app.services.document_access import assert_readable, assert_writable, visibility_filter
from app.services.collaboration_auth import current_actor_in_transaction
from app.services.hierarchy import validate_parent_map

logger=logging.getLogger(__name__)
CATEGORY_LOCK=461021002


def view(row):
    """BIGINT均返回字符串，保持浏览器精度。"""
    from pydantic.alias_generators import to_camel
    return {to_camel(c.name): str(getattr(row,c.name)) if getattr(row,c.name) is not None and (c.name=='id' or c.name.endswith('_id') or c.name in ('created_by',)) else getattr(row,c.name)
            for c in row.__table__.columns}


async def category_lock(db): await db.execute(text('SELECT pg_advisory_xact_lock(:key)'),{'key':CATEGORY_LOCK})


async def validate_category(db, ident):
    """调用者先获取分类锁，再获取文档锁；null取消绑定。"""
    if ident is not None:
        row=await db.scalar(select(Category).where(Category.id==int(ident),Category.deleted.is_(False)))
        if row is None: raise HTTPException(400,'分类不存在')


async def pending_guard(db, document_id, *, exclude=None):
    q=select(RevisionOperation.id).where(RevisionOperation.document_id==document_id,RevisionOperation.state.in_(['pending','conflict']))
    if exclude is not None:q=q.where(RevisionOperation.id!=exclude)
    if await db.scalar(q):raise HTTPException(409,'文档有未确认的正文变更，请先核查恢复')


async def locked_document(db, ident, actor, *, write=False):
    row=await db.scalar(select(Document).where(Document.id==ident,Document.deleted.is_(False)).with_for_update())
    if row is None:raise HTTPException(404,'文档不存在')
    (assert_writable if write else assert_readable)(row,actor)
    await pending_guard(db,ident)
    return row


class CollaborationService:
    def __init__(self,factory):self.factory=factory

    async def tree(self):
        async with self.factory() as db:
            rows=list((await db.scalars(select(Category).where(Category.deleted.is_(False)).order_by(Category.sort,Category.created_at,Category.id))).all())
        validate_parent_map({r.id:r.parent_id for r in rows})
        by={}
        for r in rows:by.setdefault(r.parent_id,[]).append(r)
        def build(parent):return [{**view(r),'children':build(r.id)} for r in by.get(parent,[])]
        return build(0)

    async def category_write(self,actor,payload=None,ident=None,*,remove=False):
        if not has_any_permission(actor,('document:category',)):raise HTTPException(403,'缺少分类管理权限')
        async with self.factory() as db,db.begin():
            await current_actor_in_transaction(db,actor);await category_lock(db)
            rows=list((await db.scalars(select(Category).where(Category.deleted.is_(False)))).all())
            known={r.id:r for r in rows}
            if ident is not None and ident not in known:raise HTTPException(404,'分类不存在')
            if remove:
                if any(r.parent_id==ident for r in rows):raise HTTPException(400,'请先删除子分类')
                if await db.scalar(select(Document.id).where(Document.category_id==ident,Document.deleted.is_(False)).limit(1)):raise HTTPException(400,'分类下还有文档')
                known[ident].deleted=True;return {'id':str(ident)}
            values=payload.model_dump(exclude_unset=ident is not None)
            if 'parent_id' in values:values['parent_id']=int(values['parent_id'])
            if ident is None:
                ident=await next_snowflake_id_async();row=Category(id=ident,**values);db.add(row)
            else:
                row=known[ident]
                for key,value in values.items():setattr(row,key,value)
            parents={r.id:r.parent_id for r in rows};parents[ident]=row.parent_id or 0
            validate_parent_map(parents);await db.flush();await db.refresh(row)
            return {**view(row),'children':[]}

    async def flags(self,ident,actor):
        async with self.factory() as db:
            return {'liked':bool(await db.scalar(select(DocumentLike.id).where(DocumentLike.document_id==ident,DocumentLike.user_id==actor.user_id))),
                'favorited':bool(await db.scalar(select(DocumentFavorite.id).where(DocumentFavorite.document_id==ident,DocumentFavorite.user_id==actor.user_id)))}

    async def notify(self, doc, actor, kind, content=''):
        """通知采用 best-effort 投递：独立提交，失败不重放/回滚互动。"""
        if doc['author_id'] is None or doc['author_id']==actor.user_id:return
        try:
            async with self.factory() as db,db.begin():
                db.add(Notification(id=await next_snowflake_id_async(),user_id=doc['author_id'],type=kind,
                    title=((actor.real_name or actor.username)+('赞了你的文档' if kind=='like' else '评论了你的文档'))[:100],
                    content=('《'+doc['title']+'》'+('：'+content[:80] if content else ''))[:2000],
                    document_id=doc['id'],sender_id=actor.user_id,sender_name=(actor.real_name or actor.username)[:50]))
        except Exception as exc:logger.warning('Notification not saved: document_id=%s type=%s error=%s',doc['id'],kind,type(exc).__name__)

    async def toggle(self, ident, actor, favorite=False):
        model=DocumentFavorite if favorite else DocumentLike
        column='favourite_count' if favorite else 'like_count'
        async with self.factory() as db,db.begin():
            await current_actor_in_transaction(db,actor)
            doc=await locked_document(db,ident,actor)
            row=await db.scalar(select(model).where(model.document_id==ident,model.user_id==actor.user_id))
            active=row is None
            if row:await db.delete(row)
            else:db.add(model(id=await next_snowflake_id_async(),document_id=ident,user_id=actor.user_id))
            count=max(0,getattr(doc,column)+(1 if active else -1))
            # 核心计数字段原子写，避免onupdate更新正文来源时间。
            await db.execute(update(Document).where(Document.id==ident).values(**{column:count,'updated_at':Document.updated_at}))
            note={'id':doc.id,'title':doc.title,'author_id':doc.author_id}
        if active and not favorite:await self.notify(note,actor,'like')
        return {'favorited' if favorite else 'liked':active,'favouriteCount' if favorite else 'likeCount':count}

    async def favorites(self,actor,page,size):
        async with self.factory() as db:
            conditions=[DocumentFavorite.user_id==actor.user_id,Document.deleted.is_(False)]
            scope=visibility_filter(actor)
            if scope is not None:conditions.append(scope)
            q=select(Document).join(DocumentFavorite,DocumentFavorite.document_id==Document.id).where(*conditions)
            total=await db.scalar(select(func.count()).select_from(q.subquery()))
            rows=(await db.scalars(q.order_by(DocumentFavorite.created_at.desc(),DocumentFavorite.id.desc()).offset((page-1)*size).limit(size))).all()
            from app.schemas.document import DocumentResponse
            items=[DocumentResponse.model_validate(r).model_dump(mode='json',by_alias=True) for r in rows]
            return {'items':items,'total':total,'page':page,'pageSize':size}

    async def comments(self,ident,actor,page,size):
        async with self.factory() as db,db.begin():
            await locked_document(db,ident,actor)
            roots=(await db.scalars(select(Comment).where(Comment.document_id==ident,Comment.deleted.is_(False),Comment.parent_id.is_(None)).order_by(Comment.created_at,Comment.id).offset((page-1)*size).limit(size))).all()
            # 分页以顶层评论为单位；每页回复有硬上限，过大明确提示而非静默丢失。
            replies=(await db.scalars(select(Comment).where(Comment.document_id==ident,Comment.parent_id.in_([r.id for r in roots]),Comment.deleted.is_(False)).order_by(Comment.created_at,Comment.id).limit(1001))).all()
            if len(replies)>1000:raise HTTPException(413,'此页回复过多，请减少每页评论数')
            return [view(r) for r in [*roots,*replies]]

    async def comment_write(self,ident,actor,payload=None,comment_id=None):
        async with self.factory() as db,db.begin():
            await current_actor_in_transaction(db,actor);doc=await locked_document(db,ident,actor)
            if payload:
                parent=int(payload.parent_id) if payload.parent_id else None
                if parent:
                    row=await db.scalar(select(Comment).where(Comment.id==parent,Comment.document_id==ident,Comment.deleted.is_(False)))
                    if row is None or row.parent_id is not None:raise HTTPException(400,'只能回复本篇文档中存在的顶层评论')
                row=Comment(id=await next_snowflake_id_async(),document_id=ident,user_id=actor.user_id,user_name=(actor.real_name or actor.username)[:50],content=payload.content,parent_id=parent)
                db.add(row);await db.flush();await db.refresh(row)
                result={'comment':view(row)};count=doc.comment_count+1
            else:
                row=await db.scalar(select(Comment).where(Comment.id==comment_id,Comment.document_id==ident,Comment.deleted.is_(False)))
                if row is None:raise HTTPException(404,'评论不存在')
                if not actor.is_admin and row.user_id!=actor.user_id:raise HTTPException(403,'只能删除自己的评论')
                deleted=await db.execute(update(Comment).where(Comment.document_id==ident,Comment.deleted.is_(False),(Comment.id==row.id)|(Comment.parent_id==row.id)).values(deleted=True))
                count=max(0,doc.comment_count-deleted.rowcount);result={}
            await db.execute(update(Document).where(Document.id==ident).values(comment_count=count,updated_at=Document.updated_at))
            note={'id':doc.id,'title':doc.title,'author_id':doc.author_id}
        if payload:await self.notify(note,actor,'comment',payload.content)
        return {**result,'commentCount':count}

    async def notifications(self,actor,page,size):
        async with self.factory() as db:
            total=await db.scalar(select(func.count()).select_from(Notification).where(Notification.user_id==actor.user_id))
            rows=(await db.scalars(select(Notification).where(Notification.user_id==actor.user_id).order_by(Notification.created_at.desc(),Notification.id.desc()).offset((page-1)*size).limit(size))).all()
            ids=[r.document_id for r in rows if r.document_id]
            q=select(Document.id).where(Document.id.in_(ids),Document.deleted.is_(False))
            scope=visibility_filter(actor)
            if scope is not None:q=q.where(scope)
            visible=set((await db.scalars(q)).all());items=[]
            for r in rows:
                item=view(r)
                if r.document_id and r.document_id not in visible:item.update(title='关联文档已不可访问',content=None,documentId=None)
                items.append(item)
            return {'items':items,'total':total,'page':page,'pageSize':size}

    async def mark_read(self,actor,ident=None):
        async with self.factory() as db,db.begin():
            await current_actor_in_transaction(db,actor)
            q=update(Notification).where(Notification.user_id==actor.user_id)
            if ident is not None:q=q.where(Notification.id==ident)
            result=await db.execute(q.values(is_read=True))
            if ident is not None and not result.rowcount:raise HTTPException(404,'通知不存在')
            return {'ok':True}

    async def broadcast(self,actor,payload):
        if not actor.is_admin:raise HTTPException(403,'仅管理员可以发送通知')
        async with self.factory() as db,db.begin():
            await current_actor_in_transaction(db,actor)
            q=select(User.id).where(User.status==1,User.deleted.is_(False))
            if payload.scope=='selected':q=q.where(User.id.in_([int(v) for v in payload.user_ids]))
            ids=list((await db.scalars(q.order_by(User.id).limit(501))).all())
            if len(ids)>500:raise HTTPException(400,'单次最多500人，请分批选择收件人')
            if not ids or payload.scope=='selected' and len(ids)!=len(payload.user_ids):raise HTTPException(400,'接收人不存在或已停用')
            for ident in ids:db.add(Notification(id=await next_snowflake_id_async(),user_id=ident,type='system',title=payload.title,content=payload.content,sender_id=actor.user_id,sender_name=(actor.real_name or actor.username)[:50]))
            return {'count':len(ids)}
