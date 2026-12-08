from dataclasses import dataclass
from hashlib import sha256
from re import Match

from langchain_text_splitters import Language, RecursiveCharacterTextSplitter
from mistune import BlockParser, BlockState

from app.core.config import Settings
from app.pipeline.types import DocumentChunk, PipelineDocument


MAX_SOURCE_BYTES = 4 * 1024 * 1024
MAX_CHUNKS = 10000


class ChunkingError(ValueError):
    """源文、标题预算或输出数量不满足本阶段分块边界。"""


@dataclass(frozen=True)
class _Heading:
    """源正文中的顶层 ATX 标题及原始字符位置。"""

    start: int
    end: int
    text: str
    level: int


class _HeadingParser(BlockParser):
    """复用 Mistune 块解析，只记录顶层标题，不将代码注释当章节。"""

    def __init__(self) -> None:
        super().__init__()
        self.headings: list[_Heading] = []

    def parse_atx_heading(self, match: Match[str], state: BlockState) -> int:
        """先执行标准标题解析，再记录源位置；嵌套引用/列表不作为章节。"""
        end = super().parse_atx_heading(match, state)
        if state.parent is None:
            token = state.tokens[-1]
            self.headings.append(_Heading(
                match.start(), min(end, len(state.src)), token["text"], token["attrs"]["level"],
            ))
        return end


def _sections(source: str) -> list[tuple[_Heading | None, str]]:
    """按源位置划章节，移出标题行；保留正文原换行和缩进。"""
    parser = _HeadingParser()
    state = BlockState()
    state.process(source)
    parser.parse(state)
    if not parser.headings:
        return [(None, source)]
    sections = [(None, source[:parser.headings[0].start])]
    for index, heading in enumerate(parser.headings):
        end = parser.headings[index + 1].start if index + 1 < len(parser.headings) else len(source)
        sections.append((heading, source[heading.end:end]))
    return sections


class ChunkingService:
    """在本地拆分源正文，返回带上下文和元数据的块列表。

    不读写数据库、不生成图片签名、不请求模型、不消费 MQ。
    同一文档和配置生成相同块 ID；ID 不包含正文版本。
    标题识别支持顶层 # 至 ######，不保证超长代码/表格保持完整结构。
    """

    def __init__(self, config: Settings) -> None:
        self.size = config.rag_chunk_size_chars
        self.overlap = config.rag_chunk_overlap_chars

    def chunk(self, document: PipelineDocument) -> list[DocumentChunk]:
        """先为标题保留预算，递归分割正文，再构造完整块元数据。"""
        # 阶段1：输入检查；字节上限与后续字符预算分别计量。
        source = document.content
        source_bytes = len(source.encode("utf-8"))
        if source_bytes > MAX_SOURCE_BYTES:
            raise ChunkingError("源正文超过4 MiB")
        if not source.strip():
            return []

        # 阶段2：识别章节；变量保留完整结果，方便调试观察。
        sections = _sections(source)
        parts: list[tuple[str, str | None]] = []
        for section_index, (heading, body) in enumerate(sections):
            prefix = f"{'#' * heading.level} {heading.text}\n\n" if heading is not None else ""
            budget = overlap_budget = None
            raw_texts: list[str] = []
            texts: list[str] = []
            if not body.strip():
                texts = [prefix.rstrip("\r\n")] if prefix else []
            else:
                # 阶段3：标题先占预算，剩余空间用于切分正文。
                budget = self.size - len(prefix)
                if budget < 1:
                    raise ChunkingError("章节标题占满块预算，请增大块大小")
                overlap_budget = min(self.overlap, budget - 1)
                splitter = RecursiveCharacterTextSplitter.from_language(
                    Language.MARKDOWN,
                    chunk_size=budget,
                    chunk_overlap=overlap_budget,
                    length_function=len,
                    keep_separator=True,
                    strip_whitespace=False,
                )
                # 阶段4：库先返回正文块，再添加章节前缀。
                raw_texts = splitter.split_text(body)
                texts = [prefix + text for text in raw_texts if text.strip()]
            if len(parts) + len(texts) > MAX_CHUNKS:
                raise ChunkingError("分块数量超过10000")
            for text in texts:
                if len(text) > self.size:
                    raise ChunkingError("最终块超过字符预算")
                parts.append((text, heading.text if heading is not None else None))

        # 阶段5：为每块构造元数据；显式循环便于逐块观察。
        total = len(parts)
        chunks: list[DocumentChunk] = []
        for index, (text, heading_text) in enumerate(parts):
            chunk = DocumentChunk(
                chunk_id=sha256(f"{document.id}:{index}".encode("utf-8")).hexdigest(),
                document_id=document.id,
                document_title=document.title,
                content=text,
                heading=heading_text,
                chunk_index=index,
                total_chunks=total,
                category_id=document.category_id,
                author_id=document.author_id,
                team_id=document.team_id,
                doc_status=document.status,
                is_public=document.is_public,
                publish_time=document.publish_time,
            )
            chunks.append(chunk)
        return chunks
