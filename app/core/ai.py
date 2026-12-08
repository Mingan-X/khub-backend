"""已采用ChatOpenAI/异步SDK的独立回答资源，不混用KG/Embedding配置。"""

from contextlib import asynccontextmanager
import logging
import httpx2
from langchain_openai import ChatOpenAI
from fastapi import HTTPException
from app.observability.tracing import observation, message_data, usage_data

logger = logging.getLogger(__name__)


class ReasoningChatOpenAI(ChatOpenAI):
    """薄适配已选兼容网关的reasoning_content；不更换SDK/供应商或强开思考。

    ChatOpenAI 1.8.0通用实现明确丢弃供应商扩展字段，故在锁定版本扩展两个钩子。
    同一轮工具续调用保留上游提供的reasoning_content；没有则不添加。
    """

    def _convert_chunk_to_generation_chunk(self, chunk, default_chunk_class, base_generation_info):
        result = super()._convert_chunk_to_generation_chunk(chunk, default_chunk_class, base_generation_info)
        choices = chunk.get("choices") or chunk.get("chunk", {}).get("choices") or []
        delta = choices[0].get("delta") or {} if choices else {}
        reasoning = delta.get("reasoning_content")
        if result is not None and isinstance(reasoning, str) and reasoning:
            result.message.additional_kwargs["reasoning_content"] = reasoning
        return result

    def _get_request_payload(self, input_, *, stop=None, **kwargs):
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        original = self._convert_input(input_).to_messages()
        if payload.get("tools"):
            for source, target in zip(original, payload.get("messages", [])):
                reasoning = source.additional_kwargs.get("reasoning_content")
                if source.type == "ai" and isinstance(reasoning, str) and reasoning:
                    target["reasoning_content"] = reasoning
        return payload


class AnswerModel:
    """普通文本回答调用封装；不绑定工具，不将未知content块JSON回显。"""

    def __init__(self, model=None):
        self.model = model
        self.calls = self.failures = 0
        self.last_usage = None
        self.last_model = None

    @property
    def configured(self):
        """配置状态，不把客户端存在描述为供应商已成功返回。"""
        return self.model is not None

    async def answer(self, messages):
        with observation('plain-answer', input=message_data(messages), kind='generation',
                         model=getattr(self.model, 'model_name', None)) as span:
            value = await self._answer(messages)
            span.update(output=value, usage_details=usage_data(self.last_usage))
            return value

    async def _answer(self, messages):
        """只返回文本，保留脱敏用量/模型声明供验收，不日志问题或资料。"""
        if not self.configured:
            raise HTTPException(503, "未配置知识库回答模型")
        self.calls += 1
        self.last_usage = self.last_model = None
        try:
            result = await self.model.ainvoke(messages)
            metadata = getattr(result, "response_metadata", {}) or {}
            if metadata.get("finish_reason") in {"length", "content_filter", "tool_calls", "function_call"}:
                raise ValueError("回答未正常完成")
            content = result.content
            if isinstance(content, list):
                if any(not isinstance(item, dict) for item in content):
                    raise ValueError("未知响应内容")
                content = "".join(item["text"] for item in content
                                  if item.get("type") == "text" and isinstance(item.get("text"), str))
            if not isinstance(content, str) or not content.strip() or len(content) > 20000:
                raise ValueError("无有效文本回答")
            self.last_usage = getattr(result, "usage_metadata", None)
            self.last_model = metadata.get("model_name")
            return content.strip()
        except Exception as exc:
            self.failures += 1
            logger.warning("RAG answer model failed: error=%s", type(exc).__name__)
            raise HTTPException(502, "回答模型暂时不可用或未返回有效文本") from None


@asynccontextmanager
async def create_answer_model(config, *, transport=None):
    """构造时不发请求，退出清引用/连接；未配置仅保留明确不可调用对象。"""
    key = config.ai_chat_api_key
    if not key or not key.get_secret_value().strip() or not config.ai_chat_base_url or not config.ai_chat_model:
        yield AnswerModel()
        return
    timeout = httpx2.Timeout(config.ai_chat_timeout_seconds, connect=5)
    async with httpx2.AsyncClient(timeout=timeout, trust_env=False, follow_redirects=False, transport=transport) as client:
        async def get_key():
            return key.get_secret_value().strip()
        model = ReasoningChatOpenAI(api_key=get_key, base_url=config.ai_chat_base_url, model=config.ai_chat_model,
                           temperature=0.2, max_tokens=config.ai_chat_max_tokens, max_retries=0,
                           timeout=timeout, use_responses_api=False, http_async_client=client,
                           openai_proxy=None, http_socket_options=())
        service = AnswerModel(model)
        try:
            yield service
        finally:
            service.model = None
