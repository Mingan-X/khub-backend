from dataclasses import dataclass
from pathlib import PurePosixPath


class TextFileParseError(ValueError):
    """文件内容或名称不满足文本解析规则。"""


@dataclass
class ParsedTextFile:
    """文本解析结果；只保存内存数据，不访问数据库。"""

    title: str
    """根据文件名生成的文档标题。"""

    content: str
    """解码后的正文，保留原有换行和缩进。"""

    extension: str
    """不带点的小写扩展名，只支持 txt/md。"""

    file_size: int
    """原始文件的字节数，包括可能存在的 BOM。"""


def parse_text_file(
    filename: str | None,
    data: bytes,
) -> ParsedTextFile:
    """解析 TXT/MD 文件，返回正文及文件信息。

    Args:
        filename: 客户端文件名，用于识别格式和生成标题。
        data: 已读取的原始文件字节。

    Returns:
        标题、正文、扩展名和原始文件字节数。

    Raises:
        TextFileParseError: 格式不支持、内容为空、
            UTF-8 无效或标题不符合要求。
    """
    # 这里只处理文件名字符串，不读取客户端提供的路径。
    path = PurePosixPath((filename or "").replace("\\", "/"))
    extension = path.suffix.lower().removeprefix(".")

    if extension not in {"txt", "md"}:
        raise TextFileParseError("Only .txt and .md files are supported")

    if not data:
        raise TextFileParseError("File is empty")

    try:
        # 接受普通 UTF-8，也移除文件开头可能存在的 BOM。
        content = data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise TextFileParseError(
            "Text file must use valid UTF-8"
        ) from exc

    # 只用 strip 判断是否为空，不修改实际正文。
    if not content.strip():
        raise TextFileParseError("Parsed text is empty")

    title = PurePosixPath(path.name).stem
    if not title.strip() or len(title) > 255:
        raise TextFileParseError(
            "Title must contain 1 to 255 characters"
        )

    return ParsedTextFile(
        title=title,
        content=content,
        extension=extension,
        file_size=len(data),
    )
