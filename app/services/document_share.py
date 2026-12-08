"""匿名分享是显式对象授权；每次读取复核发布代、创建者权限和正文。"""
import copy
import hashlib
import secrets
from datetime import datetime, UTC, timedelta
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from fastapi import HTTPException
from app.models.collaboration import DocumentShare
from app.models.document import Document
from app.models.auth import User
from app.core.snowflake import next_snowflake_id_async
from app.core.permissions import has_any_permission, effective_permission_codes
from app.services.auth import role_codes
from app.services.collaboration_auth import current_actor_in_transaction
from app.services.document_access import assert_writable
from app.services.query_scope import source_key
from app.services.rag_access import body_fingerprint
from app.services.image_assets import load_bound_assets,render_image_assets
from app.services.collaboration import locked_document,pending_guard

LIMIT_SCRIPT="""local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n"""


def share_view(row):
    return {'id':str(row.id),'documentId':str(row.document_id),'code':row.token,'needPassword':bool(row.password_hash),'expireAt':row.expire_at,'createdAt':row.created_at}


class ShareService:
    def __init__(self,factory,passwords,redis,prefix):self.factory,self.passwords,self.redis,self.prefix=factory,passwords,redis,prefix

    async def manage(self,ident,actor,payload=None,revoke=None):
        encoded=None
        if payload and payload.password and payload.password.strip():encoded=await self.passwords.hash(payload.password.strip())
        async with self.factory() as db,db.begin():
            await current_actor_in_transaction(db,actor)
            doc=await locked_document(db,ident,actor,write=True)
            if not has_any_permission(actor,('document:edit',)):raise HTTPException(403,'缺少编辑权限')
            if revoke is not None:
                row=await db.scalar(select(DocumentShare).where(DocumentShare.id==revoke,DocumentShare.document_id==ident))
                if row is None:raise HTTPException(404,'分享不存在')
                row.revoked=True;return {'id':str(row.id)}
            if payload is None:
                rows=(await db.scalars(select(DocumentShare).where(DocumentShare.document_id==ident,DocumentShare.revoked.is_(False)).order_by(DocumentShare.created_at.desc()).limit(101))).all()
                if len(rows)>100:raise HTTPException(413,'分享记录过多，请关闭旧链接')
                return [share_view(r) for r in rows]
            if doc.status!=1:raise HTTPException(400,'只有已发布文档可以创建分享')
            if await db.scalar(select(DocumentShare.id).where(DocumentShare.document_id==ident,DocumentShare.revoked.is_(False)).offset(99).limit(1)):raise HTTPException(400,'请先关闭旧分享')
            for _ in range(5):
                row=DocumentShare(id=await next_snowflake_id_async(),document_id=ident,token=secrets.token_urlsafe(32),created_by=actor.user_id,
                    expire_at=None if payload.permanent else datetime.now(UTC)+timedelta(days=payload.expire_days or 7),password_hash=encoded,source_key=source_key(doc))
                try:
                    async with db.begin_nested():
                        db.add(row);await db.flush();await db.refresh(row)
                    return share_view(row)
                except IntegrityError as exc:
                    # 只重试随机码碰撞，不掩盖ID/其他数据约束错误。
                    cause=getattr(exc.orig,'__cause__',None)
                    if getattr(cause,'constraint_name','')!='kh_document_share_token_key':raise
            raise HTTPException(503,'生成分享码失败，请重试')

    async def active(self,db,code):
        row=await db.scalar(select(DocumentShare).where(DocumentShare.token==code,DocumentShare.revoked.is_(False)))
        if row is None or row.expire_at and row.expire_at<=datetime.now(UTC):raise HTTPException(404,'分享链接不存在、已过期或已失效')
        doc=await db.get(Document,row.document_id)
        if doc is None or doc.deleted or doc.status!=1 or source_key(doc)!=row.source_key:raise HTTPException(404,'文档状态已变化，分享不可用')
        await pending_guard(db,doc.id)
        creator=await db.get(User,row.created_by)
        if creator is None or creator.deleted or creator.status!=1:raise HTTPException(404,'分享不可用')
        roles=await role_codes(db,creator.id);codes=await effective_permission_codes(db,creator.id,roles)
        if 'ROLE_ADMIN' not in roles and (doc.author_id!=creator.id or 'document:edit' not in codes):raise HTTPException(404,'分享授权已失效')
        return row,doc

    async def preview(self,code):
        async with self.factory() as db:
            row,doc=await self.active(db,code)
            return {'code':code,'title':'文档分享' if row.password_hash else doc.title,'needPassword':bool(row.password_hash),'expireAt':row.expire_at}

    async def access(self,code,password,client,repository,storage):
        async with self.factory() as db:
            row,doc=await self.active(db,code)
            encoded=row.password_hash;ident=doc.id;cid=doc.content_id;key=row.source_key;expire=row.expire_at
        if encoded:
            limiter=self.prefix+'share-attempt:'+hashlib.sha256((client+'\0'+code).encode()).hexdigest()
            try:count=await self.redis.eval(LIMIT_SCRIPT,1,limiter)
            except Exception:raise HTTPException(503,'访问校验暂不可用') from None
            if count>10:raise HTTPException(429,'尝试过于频繁，请稍后重试')
            valid,_=await self.passwords.verify((password or '').strip(),encoded)
            if not valid:raise HTTPException(403,'分享密码不正确')
        body=await repository.get_by_content_id(cid)
        proof=body_fingerprint(body,str(ident))
        if proof is None:raise HTTPException(503,'分享正文暂不可用')
        assets=load_bound_assets(body,ident)
        signer=copy.copy(storage)
        remaining=(expire-datetime.now(UTC)).total_seconds() if expire else 60
        if remaining<1:raise HTTPException(404,'分享已过期')
        signer.download_ttl=max(1,min(60,int(remaining)))
        content=await render_image_assets(body['content'],assets,signer)
        async with self.factory() as db:
            current,doc=await self.active(db,code)
            if current.password_hash!=encoded or current.source_key!=key or doc.content_id!=cid:raise HTTPException(409,'分享状态发生变化')
            if body_fingerprint(await repository.get_by_content_id(cid),str(ident))!=proof:raise HTTPException(409,'分享正文发生变化')
            return {'title':doc.title,'summary':doc.summary,'content':content,'expireAt':current.expire_at}
