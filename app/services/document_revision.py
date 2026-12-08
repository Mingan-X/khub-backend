"""PG预备意图→Mongo单文档CAS→PG提交历史；不伪装跨库原子事务。"""
import hashlib
from datetime import datetime, UTC
from bson import ObjectId
from sqlalchemy import select,update
from app.services.query_scope import source_key
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi import HTTPException
from app.models.document import Document
from app.models.collaboration import DocumentVersion, RevisionOperation
from app.models.document_status import DocumentStatus
from app.core.snowflake import next_snowflake_id_async
from app.services.collaboration import category_lock,validate_category,pending_guard
from app.services.document_access import assert_writable,stamp_update
from app.services.collaboration_auth import current_actor_in_transaction
from app.services.image_assets import normalize_image_source,validate_asset_references,load_bound_assets,render_image_assets
from app.schemas.image_asset import ImageAsset
from app.services.rag_access import body_fingerprint
from app.services.team_access import validate_binding


def digest(content):return hashlib.sha256(content.encode()).hexdigest()


async def snapshot(db,doc,version,content,assets,actor_id):
    """同一文档版本只能对应一份内容；重复恢复验证相等，不吞任意唯一冲突。"""
    row=await db.scalar(select(DocumentVersion).where(DocumentVersion.document_id==doc.id,DocumentVersion.version==version))
    if row:
        if row.content!=content or row.image_assets!=assets:raise HTTPException(409,'历史版本与当前正文不一致')
        return row
    row=DocumentVersion(id=await next_snowflake_id_async(),document_id=doc.id,version=version,title=doc.title,content=content,
        summary=doc.summary,word_count=doc.word_count,image_assets=assets,created_by=actor_id)
    db.add(row);return row


async def prepare_update(db,repository,ident,payload,storage,actor,require_approval,assets_override=None,*,has_pipeline=True):
    """预备事务先保存旧快照/目标意图，再允许Mongo写入。"""
    from app.services.document import _build_content_summary
    values=payload.model_dump(exclude_unset=True)
    async with db.begin():
        await category_lock(db)
        if actor:await current_actor_in_transaction(db,actor)
        doc=await db.scalar(select(Document).where(Document.id==ident,Document.deleted.is_(False)).with_for_update())
        if doc is None:return None
        assert_writable(doc,actor);await pending_guard(db,ident)
        if doc.status not in (0,1,2,3):raise HTTPException(400,'文档状态无效')
        if doc.status==3:raise HTTPException(400,'待审稿不能修改正文或恢复版本')
        if doc.status==1 and require_approval:raise HTTPException(400,'请先下架，再修改或恢复正文')
        if doc.status==1 and not has_pipeline:raise HTTPException(503,'修改已发布稿前必须提供索引投递依赖')
        if 'status' in values and values['status']!=doc.status:raise HTTPException(400,'不能同时修改正文和文档状态')
        if 'category_id' in values:await validate_category(db,values['category_id'])
        if 'team_id' in values and values['team_id']!=doc.team_id:await validate_binding(db,actor,int(values['team_id']) if values['team_id'] else None,lock=True)
        body=await repository.get_by_content_id(doc.content_id)
        proof=body_fingerprint(body,str(ident))
        if proof is None:raise HTTPException(409,'当前正文不存在或损坏')
        if '\x00' in body['content']:raise HTTPException(409,'历史正文含NUL，需显式核查，未静默改写')
        assets=load_bound_assets(body,ident) if assets_override is None else tuple(ImageAsset.model_validate(a) for a in assets_override)
        content=values.pop('content')
        if storage is not None:content=normalize_image_source(content,assets,storage)
        validate_asset_references(content,assets)
        if len(content.encode())>4*1024*1024:raise HTTPException(413,'正文超过4MiB')
        if doc.status==1 and not content.strip():raise HTTPException(400,'空正文不能发布')
        old_assets=[a.model_dump(mode='json') for a in load_bound_assets(body,ident)]
        await snapshot(db,doc,proof[0],body['content'],old_assets,actor.user_id if actor else None)
        for key in ('category_id','team_id','author_id','update_by'):
            if values.get(key) is not None:values[key]=int(values[key])
        values.pop('status',None)
        operation=RevisionOperation(id=await next_snowflake_id_async(),document_id=ident,kind='update',state='pending',expected_version=proof[0],expected_digest=proof[1],
            created_by=actor.user_id if actor else None,payload={'source_key':source_key(doc),'expected_assets':old_assets,'content_id':doc.content_id,'content':content,'summary':values.get('summary') if values.get('summary') is not None else _build_content_summary(content),'metadata':values,'image_assets':[a.model_dump(mode='json') for a in assets]})
        db.add(operation);await db.flush()
        return operation


async def prepare_create(db,repository,payload,assets,storage,actor,require_approval):
    from app.services.document import _build_content_summary
    ident=await next_snowflake_id_async()
    if payload.status not in (None,0,1) or payload.status==1 and require_approval:raise HTTPException(400,'请先创建草稿后提交发布')
    content=normalize_image_source(payload.content,assets,storage) if storage else payload.content
    validate_asset_references(content,assets)
    if not content.strip() or len(content.encode())>4*1024*1024:raise HTTPException(400,'正文必须非空且不超过4MiB')
    async with db.begin():
        await category_lock(db)
        if actor:await current_actor_in_transaction(db,actor)
        await validate_category(db,payload.category_id)
        if actor and payload.team_id is not None:await validate_binding(db,actor,int(payload.team_id),lock=True)
        values=payload.model_dump(mode='json');values['content']=content
        op=RevisionOperation(id=await next_snowflake_id_async(),document_id=ident,kind='create',state='pending',expected_version=0,expected_digest=digest(''),created_by=actor.user_id if actor else None,
            payload={'content_id':str(ObjectId()),'content':content,'summary':payload.summary if payload.summary is not None else _build_content_summary(content),'metadata':values,'image_assets':[a.model_dump(mode='json') for a in assets]})
        db.add(op);await db.flush();return op


async def _complete(db,repository,operation_id,*,actor=None):
    """相同操作可核验后继续；Mongo结果不确定时保留pending，冲突不覆盖。"""
    from app.services.document import build_document_metadata,_count_words
    from app.schemas.document import CreateDocumentRequest
    from pymongo import ReturnDocument
    async with db.begin():
        await category_lock(db)
        op=await db.scalar(select(RevisionOperation).where(RevisionOperation.id==operation_id).with_for_update())
        if op is None:raise HTTPException(404,'变更操作不存在')
        if op.state=='conflict':raise HTTPException(409,'操作冲突，禁止自动覆盖')
        if actor:
            await current_actor_in_transaction(db,actor)
            if not actor.is_admin and actor.user_id!=op.created_by:raise HTTPException(403,'不能恢复他人操作')
        doc=await db.scalar(select(Document).where(Document.id==op.document_id).with_for_update())
        if op.state=='completed':return doc
        if op.kind=='update' and (doc is None or doc.deleted):raise HTTPException(409,'文档已不存在')
        if doc and actor:assert_writable(doc,actor)
        if op.kind=='update' and source_key(doc)!=op.payload['source_key']:raise HTTPException(409,'文档元数据已改变，停止恢复')
        if 'category_id' in op.payload['metadata']:await validate_category(db,op.payload['metadata']['category_id'])
        if actor and op.payload['metadata'].get('team_id') is not None:
            await validate_binding(db,actor,int(op.payload['metadata']['team_id']),lock=True)
        body=await repository.get_by_content_id(op.payload['content_id'])
        target=op.expected_version+1
        already=bool(body and body.get('revision_operation')==str(op.id) and body.get('version')==target and digest(body.get('content',''))==digest(op.payload['content']) and body.get('image_assets',[])==op.payload['image_assets'])
        if not already:
            if op.kind=='create':
                if body is not None:raise HTTPException(409,'创建正文与操作不一致')
                now=datetime.now(UTC)
                await repository.collection.insert_one({'_id':ObjectId(op.payload['content_id']),'documentId':str(op.document_id),
                    'content':op.payload['content'],'contentLength':len(op.payload['content']),'contentSummary':op.payload['summary'],
                    'version':1,'deleted':False,'createdAt':now,'updatedAt':now,'image_assets':op.payload['image_assets'],'revision_operation':str(op.id)})
            else:
                if body_fingerprint(body,str(op.document_id))!=(op.expected_version,op.expected_digest):raise HTTPException(409,'正文版本冲突，未覆盖')
                if body.get('image_assets',[])!=op.payload['expected_assets']:raise HTTPException(409,'正文图片绑定发生变化，未覆盖')
                value=await repository.collection.find_one_and_update({'_id':ObjectId(op.payload['content_id']),'documentId':str(op.document_id),
                    'deleted':False,'version':op.expected_version,'content':body['content'],'image_assets':body['image_assets'] if 'image_assets' in body else {'$exists':False}},
                    {'$set':{'content':op.payload['content'],'contentLength':len(op.payload['content']),'contentSummary':op.payload['summary'],
                        'image_assets':op.payload['image_assets'],'version':target,'revision_operation':str(op.id),'updatedAt':datetime.now(UTC)}},return_document=ReturnDocument.AFTER)
                if value is None:raise HTTPException(409,'正文并发变化，未覆盖')
        if op.kind=='create':
            if doc is None:
                doc=build_document_metadata(CreateDocumentRequest.model_validate(op.payload['metadata']),op.payload['content_id'],document_id=op.document_id)
                if op.created_by:doc.author_id=doc.create_by=doc.update_by=op.created_by
                db.add(doc)
        else:
            from app.models.collaboration import DocumentShare
            await db.execute(update(DocumentShare).where(DocumentShare.document_id==doc.id).values(revoked=True))
            for name,value in op.payload['metadata'].items():setattr(doc,name,value)
            doc.word_count=_count_words(op.payload['content']);doc.update_by=op.created_by
            doc.updated_at=datetime.now(UTC).replace(tzinfo=None)
            if doc.status==1:doc.publish_time=datetime.now(UTC).replace(tzinfo=None)
        await snapshot(db,doc,target,op.payload['content'],op.payload['image_assets'],op.created_by)
        op.state='completed';await db.flush();await db.refresh(doc)
        return doc


async def complete(db,repository,operation_id,*,actor=None):
    """仅确定的版本/元数据冲突落conflict；传输异常留pending供精确重查。"""
    try:return await _complete(db,repository,operation_id,actor=actor)
    except HTTPException as exc:
        if exc.status_code==409 and '权限' not in str(exc.detail):
            async with db.begin():
                row=await db.scalar(select(RevisionOperation).where(RevisionOperation.id==operation_id).with_for_update())
                if row and row.state=='pending':row.state='conflict'
        raise


async def versions(factory,ident,actor,page,size,version_id=None,storage=None):
    async with factory() as db:
        await current_actor_in_transaction(db,actor)
        doc=await db.get(Document,ident)
        if doc is None or doc.deleted:raise HTTPException(404,'文档不存在')
        assert_writable(doc,actor);await pending_guard(db,ident)
        q=select(DocumentVersion).where(DocumentVersion.document_id==ident)
        if version_id is None:
            rows=(await db.scalars(q.order_by(DocumentVersion.version.desc()).offset((page-1)*size).limit(size))).all()
            return [{'id':str(r.id),'documentId':str(ident),'version':r.version,'documentStatus':int(doc.status),'title':r.title,'summary':r.summary,'wordCount':r.word_count,'createdAt':r.created_at} for r in rows]
        row=await db.scalar(q.where(DocumentVersion.id==version_id))
        if row is None:raise HTTPException(404,'历史版本不存在')
        assets=tuple(ImageAsset.model_validate(a) for a in row.image_assets)
        rendered=await render_image_assets(row.content,assets,storage)
        await db.refresh(doc);await current_actor_in_transaction(db,actor);assert_writable(doc,actor);await pending_guard(db,ident)
        if doc.deleted:raise HTTPException(404,'文档不存在')
        return {'id':str(row.id),'documentId':str(ident),'version':row.version,'title':row.title,'summary':row.summary,'content':rendered,'sourceContent':row.content,'wordCount':row.word_count,'createdAt':row.created_at}
