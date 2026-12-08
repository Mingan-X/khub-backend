"""V17意图约束的LangChain Agent→UI Message SSE；只保存完整最终回答。"""

import asyncio
import json
import logging
import re
from uuid import uuid4
from contextlib import aclosing
from typing import Annotated
from fastapi import HTTPException
from pydantic import Field
from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware, ModelCallLimitMiddleware, ToolCallLimitMiddleware
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.tools import tool
from app.schemas.ai import ChatResponse, ChatSource
from app.services.ai_chat import INSUFFICIENT, cited_sources, excerpt
from app.services.web_search import public_url
from app.observability.tracing import observation, message_data, usage_data
from app.evaluation.capture import active_capture, reserve_model, EvalCapture
from app.services.agentic_retrieval import RetrievalTurn, RoutePlan, classify, isolated_text, system_for_plan

logger = logging.getLogger(__name__)

def packet(kind, **fields):
    """JSON编码隔离换行，遵循AI SDK SSE，不维护自定义浏览器解析器。"""
    return "data: " + json.dumps({"type": kind, **fields}, ensure_ascii=False, allow_nan=False) + "\n\n"


def text_content(message):
    content = message.content
    if isinstance(content, str):
        return content
    return "".join(part.get("text", "") for part in content
        if isinstance(part, dict) and part.get("type") == "text" and isinstance(part.get("text"), str))


def reasoning_content(message):
    """只取明确文本字段，未知内容/加密内容不回显，不从答案猜测思考。"""
    direct = message.additional_kwargs.get("reasoning_content")
    if isinstance(direct, str):
        return direct, "reasoning"
    parts = message.content if isinstance(message.content, list) else []
    summaries, reasoning = [], []
    for part in parts:
        if not isinstance(part, dict) or part.get("type") != "reasoning":
            continue
        if isinstance(part.get("reasoning"), str):
            reasoning.append(part["reasoning"])
        for value in part.get("summary", []) if isinstance(part.get("summary"), list) else []:
            if isinstance(value, dict) and isinstance(value.get("text"), str):
                summaries.append(value["text"])
    return ("".join(summaries), "summary") if summaries else ("".join(reasoning), "reasoning")


def final_sources(answer, hits, web_items, *, conversation=False, graph_sources=()):
    """验证编号和实际网页链接；链接存在不是事实正确性的证明。"""
    if answer == INSUFFICIENT:
        return []
    urls = re.findall(r"https?://[^\s<>\[\]()]+", answer)
    allowed = {item["url"] for item in web_items}
    if any(not public_url(url) or url not in allowed for url in urls):
        raise HTTPException(502, "回答包含未核实的网页链接")
    if re.search(r"\]\(\s*(?!https?://)[^)]*\)", answer, re.I):
        raise HTTPException(502, "回答包含不支持的链接")
    graph_numbers = re.findall(r'\[G([0-9]+)\]', answer)
    graph_map = {s.index: s for s in graph_sources}
    if any(n.startswith('0') or len(n) > 3 or int(n) not in graph_map for n in graph_numbers):
        raise HTTPException(502, '回答中的图谱引用缺失或无效')
    sources = cited_sources(answer, hits) if re.search(r"\[\d+\]", answer) else []
    sources.extend(graph_map[n] for n in sorted({int(n) for n in graph_numbers}))
    if sources:
        return sources
    if urls and web_items:
        return []
    if conversation and not hits and not urls:
        return []
    raise HTTPException(502, "回答中的资料引用缺失或无效")


class GuardMiddleware(AgentMiddleware):
    """每次模型前复核，使用共享模型但本轮独立guard/Agent状态；等待无PG锁。"""

    def __init__(self, check, answer, config, turn=None):
        self.check, self.answer, self.config, self.turn = check, answer, config, turn

    async def awrap_model_call(self, request, handler):
        await self.check()
        if hasattr(self.config, "chat_context_tokens"):
            from app.services.chat_memory import token_estimate
            if token_estimate([*([request.system_message] if request.system_message else []), *request.messages]) > self.config.chat_context_tokens - 1000:
                raise HTTPException(413, "本轮上下文超过预算，请减少参考资料或新建会话")
        with observation('agent-model', input=message_data([*([request.system_message] if request.system_message else []), *request.messages]),
                         kind='generation', model=getattr(request.model, 'model_name', None)) as span:
            call = reserve_model('agent')
            self.answer.calls += 1
            try:
                async with asyncio.timeout(self.config.ai_chat_timeout_seconds):
                    if self.turn and self.turn.graph_required:
                        request = request.override(model_settings={**request.model_settings, 'parallel_tool_calls': True})
                    result = await handler(request)
                for message in result.result:
                    if message.type == "ai":
                        self.answer.last_usage = getattr(message, "usage_metadata", None)
                        self.answer.last_model = message.response_metadata.get("model_name")
                        if message.response_metadata.get("finish_reason") in {"length", "content_filter", "function_call"}:
                            raise HTTPException(502, "回答被截断或未能正常完成")
                if self.turn:
                    for message in result.result:
                        if message.type != "ai":
                            continue
                        calls = getattr(message, "tool_calls", [])
                        if calls:
                            self.turn.validate_calls(calls)
                        else:
                            self.turn.require_answer()
                span.update(output=message_data(result.result), usage_details=usage_data(self.answer.last_usage))
                if call is not None: call.update(status='completed',usage=self.answer.last_usage,model=self.answer.last_model)
                return result
            except BaseException as exc:
                if call is not None: call.update(status='failed', error=type(exc).__name__)
                self.answer.failures += 1
                raise



class StreamChatService:
    """V17按意图挂工具；内部事件隔离，只有完整最终回答进入PG事务。"""

    def __init__(self, sessions, rag, web, config, memory=None, graph=None, trace=None):
        self.sessions, self.rag, self.web, self.config, self.memory = sessions, rag, web, config, memory
        self.graph = graph
        self.trace = trace

    async def events(self, payload, actor, reauthenticate):
        """正常HTTP入口固定持久化，评测开关不来自请求体。"""
        if self.trace:
            with self.trace.span('ai-chat-stream', input={'question': payload.question}, metadata={
                    'user_id': self.trace.identity(actor.user_id), 'session_id': self.trace.identity(payload.session_id)}) as span:
                async with aclosing(self._events(payload, actor, reauthenticate)) as stream:
                    async for event in stream:
                        if event.startswith('data: {'):
                            value = json.loads(event[6:])
                            if value['type'] == 'data-final': span.update(output=value['data'])
                            if value['type'] == 'data-failure': span.update(level='ERROR',status_message=value['data']['stage'],output=value['data'])
                        yield event
        else:
            async with aclosing(self._events(payload, actor, reauthenticate)) as stream:
                async for event in stream: yield event

    async def run_for_eval(self, question, actor, reauthenticate, capture):
        """共用同一SSE生成器/Agent/工具/校验；仅内部评测跳过记忆和持久化。"""
        from app.schemas.chat_stream import ChatStreamRequest
        from app.services.query_scope import actor_fingerprint
        current = await reauthenticate()
        if actor_fingerprint(current) != actor_fingerprint(actor):
            raise HTTPException(409, '评测身份已变化')
        from app.core.permissions import has_any_permission
        if not has_any_permission(current, ('search',)): raise HTTPException(403, '缺少search权限')
        payload = ChatStreamRequest(messages=[{'id': 'eval', 'role': 'user', 'parts': [{'type': 'text', 'text': question}]}])
        token = active_capture.set(capture)
        try:
            if self.trace:
                with self.trace.span('eval-turn', input={'question': question}, metadata={'case_id': capture.case_id}) as span:
                    async for _ in self._events(payload, actor, reauthenticate, capture=capture): pass
                    span.update(output={'answer': capture.answer, 'error': capture.error})
            else:
                async for _ in self._events(payload, actor, reauthenticate, capture=capture): pass
            return capture.snapshot()
        finally: active_capture.reset(token)

    async def _events(self, payload, actor, reauthenticate, *, capture=None):
        """取消会终止Agent/内部模型，不发送finish、不保存半轮。"""
        phase = 'intent'
        turn = None
        try:
            async with asyncio.timeout(self.config.rag_request_timeout_seconds), self.rag.slots:
                if capture is None: await self.sessions.preflight(actor, payload.session_id)
                yield packet('start', messageId=uuid4().hex)
                yield packet('data-status', data={'stage': 'intent', 'text': '正在识别意图…'})
                ctx = None
                if self.memory and capture is None:
                    ctx = await self.memory.prepare(payload.question, payload.session_id, actor, reauthenticate)
                    plan = ctx.plan
                    invoke = self.memory.internal
                else:
                    async def invoke(purpose, messages, timeout):
                        return await isolated_text(self.rag.answer, purpose, messages, timeout, context_tokens=self.config.chat_context_tokens)
                    plan, _ = await classify(payload.question, [], invoke, self.config.ai_query_rewrite_timeout_seconds)
                # 只为内部服务替身保留默认值；正常prepare总返回完整五类计划。
                plan = plan or RoutePlan(intent='kb' if ctx.need_retrieve else 'chitchat', standalone_query=ctx.query)

                async def check_context():
                    if capture is None: await self.sessions.preflight(actor, payload.session_id)
                    if ctx:
                        await self.memory.check(ctx, actor, reauthenticate)

                turn = RetrievalTurn(payload.question, plan, payload.top_k, self.rag.retrieval, self.web,
                    invoke, check_context, actor, reauthenticate, self.config.ai_query_rewrite_timeout_seconds, graph=self.graph)
                if capture is not None:
                    capture.turn = turn; capture.plan = plan.display(self.web.configured, self.graph is not None)
                await turn.check()
                yield packet('data-intent', data=plan.display(self.web.configured, self.graph is not None))
                if not self.rag.answer.configured:
                    raise HTTPException(503, '未配置知识库回答模型')

                @tool
                async def retrieve_knowledge(query: Annotated[str, Field(min_length=1, max_length=2000)],
                                             topK: Annotated[int, Field(ge=1, le=10)] | None = None) -> dict:
                    """检索可见知识库一次并评估；不足先rewrite_query，再用返回的query检索。最多两次。"""
                    return await turn.retrieve(query, topK)

                @tool
                async def rewrite_query() -> dict:
                    """首轮知识库不足时换不同检索词，最多一次；exhausted=true则结束知识库循环。"""
                    return await turn.rewrite()

                @tool
                async def retrieve_graph(query: Annotated[str, Field(max_length=512)] = '') -> dict:
                    """检索获准图谱实体/关系，短实体名用空格或/分隔；首次与retrieve_knowledge并行，最多两次。"""
                    return await turn.retrieve_graph(query)

                @tool
                async def web_search(query: Annotated[str, Field(min_length=1, max_length=500)],
                                     count: Annotated[int, Field(ge=1, le=5)] = 5) -> dict:
                    """只搜公开信息，纯web或知识库循环结束仍不足才允许；最多一次，不带内部专名/凭据。"""
                    return await turn.search_web(query, count)

                tools = [retrieve_knowledge, rewrite_query] if plan.allow_retrieve else []
                if turn.graph_required:
                    tools.append(retrieve_graph)
                if plan.allow_web and self.web.configured:
                    tools.append(web_search)
                if plan.allow_web and not self.web.configured:
                    # 混合意图有充分知识库资料时仍可回答；需要联网时turn.require_answer明确拒绝。
                    if not plan.allow_retrieve:
                        raise HTTPException(503, '联网搜索尚未配置或启用')
                from app.services.chat_memory import MEMORY_RULES, memory_data, merge_evidence, hit_evidence
                system = system_for_plan(plan, agent=True, graph=turn.graph_required) + MEMORY_RULES
                inputs = [HumanMessage(content=json.dumps({'question': payload.question,
                    'suggested_query': plan.standalone_query, 'suggested_public_query': plan.public_query,
                    'graph_queries': plan.graph_queries}, ensure_ascii=False))]
                if ctx:
                    phase = 'summary'
                    await self.memory.summarize(ctx, actor, reauthenticate)
                    mandatory = [SystemMessage(content=system), memory_data(ctx), *inputs]
                    inputs = [*self.memory.fit(ctx, mandatory), *mandatory[1:]]
                    for notice in ctx.notices:
                        yield packet('data-memory-notice', data={'text': notice})
                agent = create_agent(self.rag.answer.model, tools=tools, system_prompt=system,
                    middleware=[ModelCallLimitMiddleware(run_limit=8, exit_behavior='error'),
                        ToolCallLimitMiddleware(tool_name='retrieve_knowledge', run_limit=2, exit_behavior='error'),
                        ToolCallLimitMiddleware(tool_name='rewrite_query', run_limit=1, exit_behavior='error'),
                        ToolCallLimitMiddleware(tool_name='web_search', run_limit=1, exit_behavior='error'),
                        ToolCallLimitMiddleware(tool_name='retrieve_graph', run_limit=2, exit_behavior='error'),
                        GuardMiddleware(turn.check, self.rag.answer, self.config, turn)])
                phase = 'generate'
                yield packet('data-status', data={'stage': 'generate', 'text': '正在生成回答…'})
                last, opened, total = None, set(), 0
                tool_ids = set()
                # 图步数包含middleware节点，模型仍由run_limit=8独立硬限。
                stream = agent.astream_events({'messages': inputs}, version='v2', config={'recursion_limit': 96})
                async with aclosing(stream):
                    async for event in stream:
                        kind, data, run_id = event['event'], event['data'], str(event['run_id'])
                        metadata, tags = event.get('metadata', {}), event.get('tags', [])
                        if metadata.get('kh_internal') or 'kh-internal' in tags or 'memory-internal' in tags:
                            continue
                        # 只将主model节点的消息视为答案；工具内部模型即使回调漏出也不能覆盖last。
                        answer_event = metadata.get('langgraph_node') == 'model'
                        if kind == 'on_chat_model_stream' and answer_event:
                            chunk = data['chunk']
                            chunks = [('text', text_content(chunk))]
                            reasoning, label = reasoning_content(chunk)
                            if reasoning:
                                chunks.insert(0, ('reasoning', reasoning))
                            if any(value for _, value in chunks):
                                # 每个输出块仍复核身份/原文；图指纹在模型/工具边界和最终保存前复核。
                                await turn.check(graph_proofs=False)
                            for channel, value in chunks:
                                if not value:
                                    continue
                                total += len(value)
                                if total > 60000:
                                    raise HTTPException(502, '本轮模型输出超过长度预算')
                                block = channel + '-' + run_id
                                if block not in opened:
                                    if channel == 'reasoning':
                                        yield packet('data-reasoning-label', data={'label': label})
                                    yield packet(channel + '-start', id=block)
                                    opened.add(block)
                                yield packet(channel + '-delta', id=block, delta=value)
                        elif kind == 'on_chat_model_end' and answer_event:
                            output = data['output']
                            if not getattr(output, 'tool_calls', None):
                                last = output
                            for channel in ('reasoning', 'text'):
                                block = channel + '-' + run_id
                                if block in opened:
                                    yield packet(channel + '-end', id=block)
                        elif kind == 'on_tool_start' and event.get('name') in ('retrieve_knowledge', 'rewrite_query', 'web_search', 'retrieve_graph'):
                            await turn.check()
                            phase = event['name']
                            args = data.get('input', {})
                            if not isinstance(args, dict):
                                raise HTTPException(502, '工具参数无效')
                            # V14已有保护：凭据查询在回显工具卡之前也必须拒绝。
                            if phase == 'web_search':
                                self.web.validate_query(args.get('query'))
                                args = {key: value for key, value in args.items() if key in ('query', 'count')}
                            elif phase == 'retrieve_knowledge':
                                query = args.get('query')
                                if not isinstance(query, str) or not 1 <= len(query) <= 2000:
                                    raise HTTPException(502, '知识库检索词无效')
                                args = {key: value for key, value in args.items() if key in ('query', 'topK')}
                            elif phase == 'retrieve_graph':
                                from app.services.graph_chat import graph_keywords
                                args = {'query': ' / '.join(graph_keywords(args.get('query', '')))}
                            else:
                                args = {}
                            tool_ids.add(run_id)
                            yield packet('tool-input-available', toolCallId=run_id, toolName=event['name'], input=args)
                        elif kind == 'on_tool_end' and run_id in tool_ids:
                            await turn.check()
                            output = data['output']
                            if hasattr(output, 'content'):
                                output = json.loads(output.content)
                            if not isinstance(output, dict):
                                raise HTTPException(502, '工具未返回有效结果')
                            # context只给模型；页面仅接收经核验的摘要/元数据，避免重复整块正文。
                            public = {key: value for key, value in output.items() if key != 'context'}
                            yield packet('tool-output-available', toolCallId=run_id, output=public)
                            if event['name'] == 'retrieve_knowledge':
                                yield packet('data-eval', data=turn.evaluation)
                                yield packet('data-sources', id='sources', data=turn.sources() + [s.model_dump(mode='json', by_alias=True) for s in turn.graph_sources])
                                yield packet('data-rag', data={'mode': turn.result.mode, 'rerank': turn.result.rerank, 'stale': turn.result.stale})
                            if event['name'] == 'retrieve_graph':
                                yield packet('data-graph', data={k: v for k, v in public.items() if k != 'sources'})
                                yield packet('data-sources', id='sources', data=turn.sources() + [s.model_dump(mode='json', by_alias=True) for s in turn.graph_sources])
                            phase = 'generate'
                turn.require_answer()
                await turn.check()
                if last is None:
                    raise HTTPException(502, '模型未返回完整回答')
                answer = text_content(last).strip()
                if not answer or len(answer) > 20000 or getattr(last, 'tool_calls', None):
                    raise HTTPException(502, '模型未返回有效完整回答')
                sources = final_sources(answer, turn.result.hits, turn.web_items,
                    conversation=plan.intent in ('chitchat', 'profile'), graph_sources=turn.graph_sources)
                if capture is not None:
                    await turn.check()
                    capture.answer = answer
                    capture.sources = [s.model_dump(mode='json', by_alias=True) for s in sources]
                    return
                phase = 'save'
                await turn.check()
                response = ChatResponse(answer=answer, sources=sources)
                if ctx:
                    evidence = merge_evidence(ctx.evidence, hit_evidence(turn.seen), turn.graph_evidence())
                    saved = await self.sessions.append_turn(actor, payload.session_id, payload.question,
                        response, context_evidence=evidence)
                    await self.memory.committed(ctx, actor, saved, payload.question, evidence)
                else:
                    saved = await self.sessions.append_turn(actor, payload.session_id, payload.question, response)
                yield packet('data-sources', id='sources', data=[s.model_dump(mode='json', by_alias=True) for s in saved.sources])
                yield packet('data-final', data={'answer': saved.answer})
                yield packet('data-session', data={'sessionId': saved.session_id})
                yield packet('data-saved', data={'sessionId': saved.session_id})
                yield packet('finish')
                yield 'data: [DONE]\n\n'
        except Exception as exc:
            # LangGraph可能把被同批失败取消的支路包装为NodeCancelledError；保留原来源异常。
            if turn is not None and turn.failure is not None:
                exc = turn.failure
            if capture is not None:
                capture.error = {'stage': phase, 'type': type(exc).__name__, 'status': getattr(exc, 'status_code', None)}
                return
            logger.warning('Stream chat failed: stage=%s error=%s', phase, type(exc).__name__)
            if phase == 'save':
                message = '这条回答未能确认加入历史，请刷新记录核对后再决定是否重发'
            elif isinstance(exc, HTTPException):
                message = str(exc.detail)
            elif isinstance(exc, TimeoutError):
                message = '本轮请求超时，请稍后主动重试'
            else:
                message = '本轮生成未完成，请稍后主动重试'
            if phase == 'retrieve_knowledge':
                yield packet('data-eval', data={'ok': False, 'reason': 'error', 'text': '检索未完成',
                    'retried': bool(turn and turn.retrieve_count > 1), 'query': turn.first_query if turn else ''})
            yield packet('data-failure', data={'stage': phase, 'text': message})
            yield packet('error', errorText=message)
            yield 'data: [DONE]\n\n'
