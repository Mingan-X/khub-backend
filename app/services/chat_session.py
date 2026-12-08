"""本人会话管理；模型不在PG事务内执行，一整轮提交成功才返回。"""

import re
from fastapi import HTTPException
from sqlalchemy import select, func, case
from app.core.security import unauthorized, utc_now
from app.core.permissions import effective_permission_codes
from app.services.auth import role_codes
from app.core.snowflake import next_snowflake_id_async
from app.models.auth import User, AuthSession
from app.models.chat import AiSession, AiMessage
from app.schemas.ai import ChatResponse, ChatSource
from app.schemas.chat_session import SessionResponse, SessionPage, MessageResponse

DEFAULT_TITLE = "新对话"
MAX_TURNS = 200


def title_from_question(question):
    """使用首问生成会话标题，Python字符截断不会切断emoji。"""
    title = re.sub(r"\s+", " ", question).strip()
    return title[:30] + "…" if len(title) > 30 else title or DEFAULT_TITLE


async def current_actor_in_transaction(db, actor, *, lock=False):
    """写入按User→AuthSession→AiSession顺序，兼容已有账号/会话撤销锁序。"""
    user_query = select(User).where(User.id == actor.user_id)
    if lock:
        user_query = user_query.with_for_update()
    user = (await db.scalars(user_query)).one_or_none()
    if user is None or user.deleted or user.status != 1 or user.email_verified != 1:
        raise unauthorized()
    session_query = select(AuthSession).where(AuthSession.id == actor.session_id, AuthSession.user_id == actor.user_id)
    if lock:
        session_query = session_query.with_for_update()
    login = (await db.scalars(session_query)).one_or_none()
    if login is None or login.revoked_at is not None or login.expires_at <= utc_now():
        raise unauthorized()
    roles = await role_codes(db, actor.user_id)
    codes = await effective_permission_codes(db, actor.user_id, roles)
    if "ROLE_ADMIN" not in roles and "search" not in codes:
        raise HTTPException(403, "缺少search权限")


async def owned(db, actor, session_id, *, lock=False):
    """不区分不存在与别人的会话，ADMIN同样只能操作自己的聊天。"""
    statement = select(AiSession).where(AiSession.id == int(session_id), AiSession.user_id == actor.user_id)
    if lock:
        statement = statement.with_for_update()
    session = (await db.scalars(statement)).one_or_none()
    if session is None:
        raise HTTPException(404, "会话不存在")
    return session


def capacity(session):
    if session.turn_count >= MAX_TURNS:
        raise HTTPException(409, "当前会话已保存200轮，请新建对话")


class ChatSessionService:
    """查询返回当前本人快照；写操作用户/会话/两消息在同一PG事务内。"""

    def __init__(self, sessions):
        self.sessions = sessions
        self.memory = None

    async def preflight(self, actor, session_id):
        """任何检索/模型调用前验证归属和容量，结束释放PG读连接。"""
        async with self.sessions() as db:
            await current_actor_in_transaction(db, actor)
            if session_id is not None:
                capacity(await owned(db, actor, session_id))

    async def page(self, actor, query):
        """同一SQL快照获取本人总数和稳定排序页，空页仍返回正确total。"""
        async with self.sessions() as db, db.begin():
            await current_actor_in_transaction(db, actor)
            # 计数及页在同一SQL快照，空页也保留total。
            filtered = select(AiSession).where(AiSession.user_id == actor.user_id).cte("mine")
            total = select(func.count().label("total")).select_from(filtered).cte("total")
            page = select(filtered).order_by(filtered.c.updated_at.desc(), filtered.c.id.desc()).offset(
                (query.page - 1) * query.page_size).limit(query.page_size).subquery()
            from sqlalchemy import true
            rows = (await db.execute(select(total.c.total, *page.c).select_from(total.outerjoin(page, true()))
                                    .order_by(page.c.updated_at.desc(), page.c.id.desc()))).mappings().all()
            return SessionPage(items=[SessionResponse.model_validate({k: row[k] for k in ("id", "title", "created_at", "updated_at")})
                                      for row in rows if row["id"] is not None],
                               total=rows[0]["total"], page=query.page, page_size=query.page_size)

    async def create(self, actor, payload):
        """显式创建空会话，不请求模型、不伪造用户/助手消息。"""
        session_id = await next_snowflake_id_async()
        async with self.sessions() as db, db.begin():
            await current_actor_in_transaction(db, actor, lock=True)
            row = AiSession(id=session_id, user_id=actor.user_id, title=payload.title or DEFAULT_TITLE, turn_count=0)
            db.add(row)
            await db.flush()
            result = SessionResponse.model_validate(row)
        return result

    async def rename(self, actor, session_id, payload):
        """短事务读取最新会话行再改名，与追加和删除共享锁顺序。"""
        async with self.sessions() as db, db.begin():
            await current_actor_in_transaction(db, actor, lock=True)
            row = await owned(db, actor, session_id, lock=True)
            row.title, row.updated_at = payload.title, utc_now()
            await db.flush()
            result = SessionResponse.model_validate(row)
        return result

    async def remove(self, actor, session_id):
        """永久删除本人会话，由FK级联消息；与其它写操作原子协调。"""
        async with self.sessions() as db, db.begin():
            await current_actor_in_transaction(db, actor, lock=True)
            row = await owned(db, actor, session_id, lock=True)
            if self.memory and self.memory.long:
                await self.memory.long.close_scopes(db, actor, session_id)
            await db.delete(row)  # 数据库ON DELETE CASCADE，同一事务删除消息。
        result = {"message": "已删除"}
        if self.memory:
            await self.memory.short.forget(actor.user_id, session_id)
            if self.memory.long:
                status = await self.memory.long.status(actor)
                result.update(status)
                self.memory.long.start(self.memory.long.cleanup(actor))
        return result

    async def messages(self, actor, session_id):
        """返回最多400条完整历史，校验成对轮次；内容是当时快照。"""
        async with self.sessions() as db, db.begin():
            await current_actor_in_transaction(db, actor)
            # 短行锁防止计数与消息在本次读取期间追加/删除；不包含模型等待。
            row = await owned(db, actor, session_id, lock=True)
            messages = list((await db.scalars(select(AiMessage).where(AiMessage.session_id == row.id)
                .order_by(AiMessage.turn_no, case((AiMessage.role == "user", 0), else_=1))
                .limit(MAX_TURNS * 2 + 1))).all())
            if len(messages) != row.turn_count * 2 or len(messages) > MAX_TURNS * 2:
                raise HTTPException(503, "会话消息记录不完整，请联系管理员检查")
            if any(message.turn_no != index // 2 + 1 or message.role != ("user" if index % 2 == 0 else "assistant")
                   for index, message in enumerate(messages)):
                raise HTTPException(503, "会话消息顺序不完整")
            return [MessageResponse.model_validate(message) for message in messages]

    async def append_turn(self, actor, session_id, question, result, *, context_evidence=None):
        """成功结果校验后，锁内分配turn_no，两条消息/标题/计数同事务。"""
        if not isinstance(question, str) or not question.strip() or len(question) > 2000:
            raise ValueError("无效问题")
        result = ChatResponse.model_validate(result.model_dump())
        if not result.answer.strip() or len(result.answer) > 20000 or len(result.sources) > 26:
            raise ValueError("无效回答")
        sources = [item.model_dump(mode="json", by_alias=True) for item in result.sources]
        new_id = await next_snowflake_id_async() if session_id is None else int(session_id)
        user_id, assistant_id = await next_snowflake_id_async(), await next_snowflake_id_async()
        async with self.sessions() as db, db.begin():
            await current_actor_in_transaction(db, actor, lock=True)
            if session_id is None:
                row = AiSession(id=new_id, user_id=actor.user_id, title=title_from_question(question), turn_count=0)
                db.add(row)
                await db.flush()
            else:
                row = await owned(db, actor, session_id, lock=True)
            capacity(row)
            if row.turn_count == 0 and row.title == DEFAULT_TITLE:
                row.title = title_from_question(question)
            row.turn_count += 1
            row.updated_at = utc_now()
            db.add_all([
                AiMessage(id=user_id, session_id=row.id, turn_no=row.turn_count, role="user", content=question, sources=None),
                AiMessage(id=assistant_id, session_id=row.id, turn_no=row.turn_count, role="assistant", content=result.answer,
                          sources=sources or None, context_evidence=context_evidence),
            ])
            await db.flush()
            saved_id = str(row.id)
        return result.model_copy(update={"session_id": saved_id})


class SessionChatService:
    """普通接口带意图/评估重查/自动联网；不生成会话摘要。"""

    def __init__(self, sessions, rag, memory=None, web=None, graph=None, trace=None):
        self.sessions, self.rag, self.memory, self.web = sessions, rag, memory, web
        self.graph = graph
        self.trace = trace

    async def run(self, payload, actor, reauthenticate):
        if self.trace:
            with self.trace.span('ai-chat', input={'question': payload.content}, metadata={
                    'user_id': self.trace.identity(actor.user_id), 'session_id': self.trace.identity(payload.session_id)}) as span:
                result, metadata = await self._run(payload, actor, reauthenticate)
                span.update(output=result.model_dump(mode='json', by_alias=True))
                return result, metadata
        return await self._run(payload, actor, reauthenticate)

    async def _run(self, payload, actor, reauthenticate):
        await self.sessions.preflight(actor, payload.session_id)
        if self.memory:
            return await self.run_with_memory(payload, actor, reauthenticate)
        result, metadata = await self.rag.run(payload.content, payload.top_k, actor, reauthenticate, chat=True)
        # 生成之后、保存之前再次验证会话/实际使用源。模型结束后不重新收费生成。
        await self.rag.retrieval.access.revalidate(actor, reauthenticate, metadata.hits)
        saved = await self.sessions.append_turn(actor, payload.session_id, payload.content, result)
        return saved, metadata

    async def run_with_memory(self, payload, actor, reauthenticate):
        """五类意图→最多两次评估检索→按需联网→完整JSON，不做摘要。"""
        import asyncio
        import json
        from langchain_core.messages import SystemMessage, HumanMessage
        from app.services.agentic_retrieval import RetrievalTurn, RoutePlan, system_for_plan
        from app.services.chat_memory import MEMORY_RULES, memory_data, merge_evidence, hit_evidence
        from app.services.ai_stream import final_sources
        try:
            async with asyncio.timeout(self.rag.config.rag_request_timeout_seconds), self.rag.slots:
                ctx = await self.memory.prepare(payload.content, payload.session_id, actor, reauthenticate)
                plan = ctx.plan or RoutePlan(intent='kb' if ctx.need_retrieve else 'chitchat', standalone_query=ctx.query)
                async def check_context():
                    await self.sessions.preflight(actor, payload.session_id)
                    await self.memory.check(ctx, actor, reauthenticate)
                turn = RetrievalTurn(payload.content, plan, payload.top_k, self.rag.retrieval, self.web,
                    self.memory.internal, check_context, actor, reauthenticate,
                    self.rag.config.ai_query_rewrite_timeout_seconds, graph=self.graph)
                await turn.run_plain()
                await turn.check()
                if plan.intent == 'kb' and not turn.result.hits and not turn.graph_sources:
                    answer = "相关资料暂未同步，请稍后再试。" if turn.result.stale else "知识库里没有相关内容。"
                    sources = []
                else:
                    base = [SystemMessage(content=system_for_plan(plan, graph=turn.graph_required) + MEMORY_RULES), memory_data(ctx),
                        HumanMessage(content=json.dumps({'question': payload.content,
                            'knowledge': turn.answer_context(), 'web': turn.web_items,
                            'graph': [r.view for r in turn.graph_results]}, ensure_ascii=False))]
                    history = self.memory.fit(ctx, base)
                    async with asyncio.timeout(self.rag.config.ai_chat_timeout_seconds):
                        answer = await self.rag.answer.answer([base[0], *history, *base[1:]])
                    sources = final_sources(answer, turn.result.hits, turn.web_items,
                        conversation=plan.intent in ('chitchat', 'profile'), graph_sources=turn.graph_sources)
                await turn.check()
                evidence = merge_evidence(ctx.evidence, hit_evidence(turn.seen), turn.graph_evidence())
                saved = await self.sessions.append_turn(actor, payload.session_id, payload.content,
                    ChatResponse(answer=answer, sources=sources), context_evidence=evidence)
                await self.memory.committed(ctx, actor, saved, payload.content, evidence)
                return saved, turn.result
        except TimeoutError:
            raise HTTPException(503, "知识库请求超过等待预算") from None
