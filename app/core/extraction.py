"""现有 LangChain/OpenAI SDK 的 KG HTTP 生命周期，显式 JSON Mode。"""

from contextlib import asynccontextmanager

import httpx2
from langchain_openai import ChatOpenAI

from app.core.config import Settings
from app.pipeline.extraction import ExtractionService
from app.pipeline.kg_schema import LlmExtraction


@asynccontextmanager
async def create_extraction_service(config: Settings, *, transport=None):
    """仅消费独立 KG 配置；模型构造不发请求，退出清除 Runnable 引用。"""
    key = config.kg_api_key
    if key is None or not key.get_secret_value().strip() or config.kg_base_url is None or config.kg_model is None:
        yield ExtractionService(None, config.kg_max_entities, config.kg_max_relations,
                                config.kg_request_timeout_seconds)
        return
    timeout = httpx2.Timeout(config.kg_request_timeout_seconds, connect=5.0)
    async with httpx2.AsyncClient(timeout=timeout, trust_env=False, follow_redirects=False, transport=transport) as http:
        async def get_key() -> str:
            return key.get_secret_value().strip()
        model = ChatOpenAI(api_key=get_key, base_url=config.kg_base_url, model=config.kg_model,
                           temperature=0.1, max_retries=0, timeout=timeout, use_responses_api=False,
                           http_async_client=http, openai_proxy=None,
                           http_socket_options=())
        structured = model.with_structured_output(LlmExtraction, method="json_mode", include_raw=True)
        service = ExtractionService(structured, config.kg_max_entities, config.kg_max_relations,
                                    config.kg_request_timeout_seconds)
        try:
            yield service
        finally:
            service.structured_llm = None
