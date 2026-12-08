"""检索与问答两个入口；认证、search功能门禁和源文权限共同生效。"""

from typing import Annotated
from fastapi import APIRouter, Depends, Request, Response, Path, Query
from app.api.query import context, search_user
from app.schemas.ai import RagSearchRequest, ChatRequest, ChunkHit, ChatResponse
from app.schemas.chat_session import SessionQuery, SessionCreate, SessionRename, SessionResponse, SessionPage, MessageResponse
from app.pipeline.search_document import validate_document_id

router = APIRouter(tags=["RAG"])


from app.schemas.chat_stream import ChatStreamRequest
from app.core.stream_response import ChatStreamingResponse


@router.post("/ai/chat/stream")
async def stream_chat(payload: ChatStreamRequest, request: Request, actor=Depends(search_user)):
    """认证、本人会话和容量在响应头/模型之前拒绝；流内部继续复核。"""
    service = request.app.state.stream_chat_service
    await service.sessions.preflight(actor, payload.session_id)
    _, reauthenticate = context(request)
    return ChatStreamingResponse(service.events(payload, actor, reauthenticate), media_type="text/event-stream",
        headers={"x-vercel-ai-ui-message-stream": "v1", "Cache-Control": "private, no-store",
                 "X-Accel-Buffering": "no"})


def headers(response, result):
    """只返回模式/数量，帮助区别模型降级和陈旧候选，不暴露原始错误。"""
    response.headers["X-RAG-Retrieval-Mode"] = result.mode
    response.headers["X-RAG-Rerank"] = result.rerank
    response.headers["X-RAG-Stale-Candidates"] = str(result.stale)


@router.post("/rag/search", response_model=list[ChunkHit])
async def search(payload: RagSearchRequest, request: Request, response: Response, actor=Depends(search_user)):
    """返回已核验当前正文的混合检索块，实际模式由响应头说明。"""
    _, reauthenticate = context(request)
    result, metadata = await request.app.state.rag_service.run(payload.query, payload.top_k, actor, reauthenticate)
    headers(response, metadata)
    return result


@router.post("/ai/chat", response_model=ChatResponse)
async def chat(payload: ChatRequest, request: Request, response: Response, actor=Depends(search_user)):
    """五类意图、评估重查和按需联网后完整回答；普通入口不摘要。"""
    _, reauthenticate = context(request)
    result, metadata = await request.app.state.session_chat_service.run(payload, actor, reauthenticate)
    headers(response, metadata)
    return result


def session_service(request: Request):
    """返回lifespan中的会话业务服务，不建立请求外数据库事务。"""
    return request.app.state.chat_session_service


@router.get("/ai/memory")
async def memory_status(request: Request, actor=Depends(search_user)):
    return await request.app.state.chat_memory.long.status(actor)


@router.delete("/ai/memory")
async def clear_memory(request: Request, actor=Depends(search_user)):
    return await request.app.state.chat_memory.long.clear(actor)


@router.post("/ai/memory/cleanup")
async def retry_memory_cleanup(request: Request, actor=Depends(search_user)):
    service = request.app.state.chat_memory.long
    if not service.configured:
        from fastapi import HTTPException
        raise HTTPException(503, "长期记忆服务未配置，暂不能核查服务端清理")
    # 仅用户显式触发；不在失败后自动重试收费操作。
    if not service.start(service.cleanup(actor)):
        from fastapi import HTTPException
        raise HTTPException(503, "当前记忆任务较多，请稍后再尝试清理")
    return {"message": "已安排一次服务端清理核查", **await service.status(actor)}


def session_id(value: str = Path(alias="session_id", pattern=r"^[1-9][0-9]{0,18}$")):
    """路径也采用严格正BIGINT，不允许前导零/超数据库上界。"""
    from fastapi import HTTPException
    try:
        return validate_document_id(value)
    except ValueError:
        raise HTTPException(422, "会话ID必须是正BIGINT字符串") from None


@router.get("/ai/sessions", response_model=SessionPage)
async def list_sessions(query: Annotated[SessionQuery, Query()], actor=Depends(search_user), service=Depends(session_service)):
    """只分页当前用户的会话，管理员没有跨所有者豁免。"""
    return await service.page(actor, query)


@router.post("/ai/sessions", response_model=SessionResponse, status_code=201)
async def create_session(payload: SessionCreate, actor=Depends(search_user), service=Depends(session_service)):
    """创建空会话，可在第一轮成功后自动使用首问摘要标题。"""
    return await service.create(actor, payload)


@router.get("/ai/sessions/{session_id}/messages", response_model=list[MessageResponse])
async def list_messages(value=Depends(session_id), actor=Depends(search_user), service=Depends(session_service)):
    """按完成轮次恢复本人完整历史；模型上下文另经历史证据复核。"""
    return await service.messages(actor, value)


@router.patch("/ai/sessions/{session_id}", response_model=SessionResponse)
async def rename_session(payload: SessionRename, value=Depends(session_id), actor=Depends(search_user), service=Depends(session_service)):
    """更新本人会话标题，空白/超长标题由Schema拒绝。"""
    return await service.rename(actor, value, payload)


@router.delete("/ai/sessions/{session_id}")
async def delete_session(value=Depends(session_id), actor=Depends(search_user), service=Depends(session_service)):
    """永久删除本人会话和其中消息，不修改原知识库文档。"""
    return await service.remove(actor, value)
