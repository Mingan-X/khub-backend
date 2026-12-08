"""V5 实体关系抽取：只请求模型和校验内存结果，不写图或确认消息。"""

import asyncio

from langchain_core.messages import HumanMessage, SystemMessage

from app.pipeline.kg_schema import LlmExtraction, ExtractionResult, build_system_prompt, normalize_extraction


class ExtractionError(RuntimeError):
    """供应商、超时或输出契约故障；不能解释为成功抽取了零实体。"""

    def __init__(self, message: str, *, code: str = "extraction_failure", http_status: int | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.http_status = http_status


class ExtractionService:
    """组合 LangChain 的结构化 Runnable 与业务规范化；生命周期在工厂中。"""

    def __init__(self, structured_llm, max_entities: int = 12, max_relations: int = 15,
                 request_timeout: float = 60.0) -> None:
        self.structured_llm = structured_llm
        self.max_entities = max_entities
        self.max_relations = max_relations
        self.request_timeout = request_timeout

    @property
    def configured(self) -> bool:
        """有模型对象不等于真实权限或抽取质量已验证。"""
        return self.structured_llm is not None

    async def extract(self, content: str, heading: str | None, document_title: str) -> ExtractionResult:
        """发送前4000 UTF-16单位；完整JSON/正常停止/Pydantic均有效才返回。

        空白输入返回空结果。坏输入 ValueError；未配置和模型故障 ExtractionError；
        CancelledError 保持传播，让关闭通道后的未 ACK 消息可重投。
        """
        if not isinstance(content, str) or not isinstance(document_title, str):
            raise ValueError("抽取正文与标题必须是字符串")
        if heading is not None and not isinstance(heading, str):
            raise ValueError("章节标题必须是字符串或 None")
        if not content.strip():
            return ExtractionResult()
        model = self.structured_llm
        if model is None:
            raise ExtractionError("请在本机配置 KG_API_KEY、KG_BASE_URL 和 KG_MODEL")
        preview = content.encode("utf-16-le")[:8000].decode("utf-16-le", errors="ignore")
        messages = [SystemMessage(build_system_prompt(self.max_entities, self.max_relations)),
                    HumanMessage(f"文档标题: {document_title}\n章节: {heading or '无'}\n\n资料内容:\n{preview}")]
        try:
            async with asyncio.timeout(self.request_timeout):
                result = await model.ainvoke(messages)
            raw = result["raw"]
            if raw.response_metadata.get("finish_reason") != "stop":
                raise ExtractionError("KG 模型未正常完成", code="unfinished_response")
            # LangChain 的 JSON parser 可以修补不完整 JSON；这里严格读取原始文本，拒绝截断修补。
            parsed = LlmExtraction.model_validate_json(raw.content, strict=True)
            if result.get("parsing_error") is not None:
                raise ExtractionError("KG 框架解析失败", code="parser_failure")
            return normalize_extraction(parsed, self.max_entities, self.max_relations)
        except ExtractionError:
            raise
        except TimeoutError:
            raise ExtractionError("KG 抽取超过单块等待预算", code="timeout") from None
        except Exception as exc:
            status = getattr(exc, "status_code", None)
            status = status if type(status) is int and 100 <= status <= 599 else None
            raise ExtractionError(f"KG 抽取失败：{type(exc).__name__}", code=type(exc).__name__, http_status=status) from None
