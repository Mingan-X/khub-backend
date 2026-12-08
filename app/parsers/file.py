import asyncio
from dataclasses import dataclass
from pathlib import PurePosixPath

from app.parsers.mineru import MineruClient
from app.parsers.text import TextFileParseError, parse_text_file
from app.parsers.image_bundle import ParsedImage
from app.parsers.formats import LOCAL_CONTENT_TYPES, UPLOAD_CONTENT_TYPES
from app.parsers.upload_source import UploadSource, TEXT_FILE_BYTES, CLOUD_FILE_BYTES

class FileParseError(ValueError):
    """文件输入或当前支持范围不满足上传要求。"""


@dataclass
class ParsedUploadFile:
    """上传流程使用的统一解析结果。"""

    title: str
    """文件名去掉扩展名后得到的标题。"""

    content: str
    """解析后的正文。"""

    extension: str
    """小写扩展名，不含点。"""

    file_size: int
    """上传原文件的字节数。"""

    content_type: str
    """保存原文件时使用的 MIME 类型。"""

    images: tuple[ParsedImage, ...] = ()
    """解析得到的引用图片，尚未上传。"""


async def parse_uploaded_file(
    filename: str | None,
    data: bytes | UploadSource,
    mineru: MineruClient,
) -> ParsedUploadFile:
    """把支持格式转成统一正文、原文件信息和引用图片。

    不写本项目的 RustFS 或业务数据库。
    TXT/MD 复用本地解析器，PDF/Office/图片共用 MinerU 云解析。
    文件名和空输入在云请求前校验。
    """
    path = PurePosixPath((filename or "").replace("\\", "/"))
    extension = path.suffix.lower().removeprefix(".")

    if extension not in UPLOAD_CONTENT_TYPES:
        raise FileParseError(
            "不支持的文件格式；支持：" + ", ".join(UPLOAD_CONTENT_TYPES)
        )
    if not data:
        raise FileParseError("File is empty")
    limit = TEXT_FILE_BYTES if extension in LOCAL_CONTENT_TYPES else CLOUD_FILE_BYTES
    if len(data) > limit:
        raise FileParseError(f"文件不能超过 {limit // (1024 * 1024)} MiB")

    title = path.stem
    if not title.strip() or len(title) > 255:
        raise FileParseError(
            "Title must contain 1 to 255 characters"
        )
    images = ()
    if extension in LOCAL_CONTENT_TYPES:
        try:
            parsed = await asyncio.to_thread(
                parse_text_file, path.name,
                await data.text_bytes() if isinstance(data, UploadSource) else data,
            )
        except TextFileParseError as exc:
            raise FileParseError(str(exc)) from exc

        content = parsed.content
        content_type = LOCAL_CONTENT_TYPES[extension]
    else:
        result = await mineru.parse_file(path.name, data)
        content = result.markdown
        images = result.images
        content_type = UPLOAD_CONTENT_TYPES[extension]

    content = content.replace("\x00", "")
    if not content.strip():
        raise FileParseError("Parsed text is empty")

    return ParsedUploadFile(
        title, content, extension,
        len(data), content_type, images,
    )
