import asyncio
import math

from langchain_core.embeddings import Embeddings

from app.pipeline.types import DocumentChunk


MAX_EMBEDDING_INPUTS = 10000


class EmbeddingError(RuntimeError):
    """模型请求或返回结果不满足向量化要求。"""


class EmbeddingNotConfiguredError(EmbeddingError):
    """Key或Base URL未配置，不能进行真实向量化。"""


class EmbeddingInputError(ValueError):
    """文本或文本块输入不满足当前业务要求。"""


class EmbeddingService:
    """薄业务层；分批、HTTP调用和重试由LangChain负责。

    输出保持输入顺序。只生成内存结果，不写Mongo/ES或确认MQ。
    调用方必须等待全部向量成功后，才进入后续索引步骤。
    """

    def __init__(self, embeddings: Embeddings | None, dimension: int, total_timeout: float) -> None:
        """保存框架引用和校验预算；客户端寿命由工厂管理。"""
        self.embeddings = embeddings
        self.dimension = dimension
        self.total_timeout = total_timeout

    @property
    def configured(self) -> bool:
        """当前是否有可调用的框架对象；不代表供应商接口已验收。"""
        return self.embeddings is not None

    async def embed_batch(self, texts: list[str]) -> list[tuple[float, ...]]:
        """验证输入、调用框架、校验并返回不可变的向量。"""
        # 阶段1：保存本次输入，避免调用方在等待期间修改列表。
        if not isinstance(texts, list):
            raise EmbeddingInputError("输入必须是文本列表")
        inputs = texts.copy()
        if not inputs:
            return []
        if len(inputs) > MAX_EMBEDDING_INPUTS:
            raise EmbeddingInputError("本次文本数量超过10000")
        if any(not isinstance(text, str) or not text.strip() for text in inputs):
            raise EmbeddingInputError("每条输入必须是非空白字符串")
        model = self.embeddings
        if model is None:
            raise EmbeddingNotConfiguredError("请在本机配置EMBEDDING_API_KEY和EMBEDDING_BASE_URL")

        # 阶段2：一次调用框架接口；框架内部按chunk_size分批。
        try:
            async with asyncio.timeout(self.total_timeout):
                raw_vectors = await model.aembed_documents(inputs)
        except TimeoutError:
            raise EmbeddingError("向量化超过整体等待预算") from None
        except Exception as exc:
            raise EmbeddingError(f"向量化请求失败：{type(exc).__name__}") from None

        # 阶段3：全部结果有效才返回，拒绝缺失、维数错误和占位向量。
        if not isinstance(raw_vectors, list) or len(raw_vectors) != len(inputs):
            raise EmbeddingError("返回向量数量与输入不一致")
        vectors: list[tuple[float, ...]] = []
        for index, raw in enumerate(raw_vectors):
            if not isinstance(raw, (list, tuple)) or len(raw) != self.dimension:
                raise EmbeddingError(f"第{index}个向量维数错误")
            if any(type(value) not in (int, float) for value in raw):
                raise EmbeddingError(f"第{index}个向量包含非数值")
            try:
                vector = tuple(float(value) for value in raw)
            except OverflowError:
                raise EmbeddingError(f"第{index}个向量数值越界") from None
            if not all(math.isfinite(value) for value in vector) or not any(vector):
                raise EmbeddingError(f"第{index}个向量包含非有限数值或为全零")
            vectors.append(vector)
        return vectors

    async def embed(self, text: str) -> tuple[float, ...]:
        """单条文本复用同样的请求与校验规则。"""
        vectors = await self.embed_batch([text])
        return vectors[0]

    async def embed_chunks(self, chunks: list[DocumentChunk]) -> list[DocumentChunk]:
        """阶段4：为冻结块构造带向量的新模型，保留源内容和元数据。"""
        if not isinstance(chunks, list) or any(not isinstance(chunk, DocumentChunk) for chunk in chunks):
            raise EmbeddingInputError("输入必须是DocumentChunk列表")
        blocks = chunks.copy()
        texts = [chunk.content for chunk in blocks]
        vectors = await self.embed_batch(texts)
        return [DocumentChunk.model_validate({**chunk.model_dump(), "embedding": vector})
                for chunk, vector in zip(blocks, vectors)]
