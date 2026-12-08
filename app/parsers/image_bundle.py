import posixpath
import zlib
from dataclasses import dataclass
from html.parser import HTMLParser
from io import BytesIO
from pathlib import PurePosixPath
from urllib.parse import unquote, urlsplit
from zipfile import (
    BadZipFile,
    ZipFile,
    ZipInfo,
    ZIP_DEFLATED,
    ZIP_STORED,
)

import mistune
from mistune.plugins.math import math_in_list, math_in_quote


MAX_ZIP_BYTES = 20 * 1024 * 1024
MAX_MARKDOWN_BYTES = 4 * 1024 * 1024
MAX_IMAGE_BYTES = 5 * 1024 * 1024
MAX_TOTAL_IMAGE_BYTES = 20 * 1024 * 1024
MAX_IMAGES = 32

IMAGE_TYPES = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".bmp": "image/bmp",
}


class ImageBundleError(ValueError):
    """结果包、图片引用或本轮资源上限不满足要求。"""


@dataclass
class ParsedImage:
    """真正被正文引用的图片，尚未上传或获得资源 ID。"""

    path: str
    """图片在 ZIP 中的规范路径。"""

    content_type: str
    """根据支持的扩展名确定的 MIME，不等于内容安全检测。"""

    data: bytes
    """从 ZIP 读取的原始图片字节。"""

    references: tuple[str, ...]
    """指向同一图片的正文引用，供后续改写地址使用。"""

    @property
    def filename(self) -> str:
        """仅取文件名末段，供对象存储生成安全 key。"""
        return PurePosixPath(self.path).name


@dataclass
class ImageBundle:
    """原 Markdown 和去重后的引用图片。"""

    markdown: str
    images: tuple[ParsedImage, ...]


class _HtmlReferences(HTMLParser):
    """读取 HTML 中的图片地址，不执行 HTML。"""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.references: list[tuple[str, bool]] = []

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        """识别 img.src，以及指向图片的 a.href。"""
        attr_name = {"img": "src", "a": "href"}.get(tag.lower())
        if attr_name is None:
            return

        if tag.lower() == "img" and any(
            key == "srcset" for key, _ in attrs
        ):
            raise ImageBundleError("本轮暂不支持 img.srcset")

        values = [
            value for key, value in attrs
            if key == attr_name
        ]
        if len(values) > 1:
            raise ImageBundleError(
                "图片相关标签包含重复地址属性"
            )

        if values and values[0] is not None:
            self.references.append(
                (values[0], tag.lower() == "img")
            )


def _references(markdown: str) -> list[tuple[str, bool]]:
    """使用结构树识别图片和图片链接，跳过代码与公式。"""
    # 每次创建解析器，避免不同请求共享可变解析状态。
    parser = mistune.create_markdown(
        renderer="ast",
        plugins=[
            "table",
            "math",
            "strikethrough",
            "task_lists",
            "footnotes",
            math_in_quote,
            math_in_list,
        ],
    )
    tokens = parser(markdown)
    result: list[tuple[str, bool]] = []
    stack = list(reversed(tokens))

    while stack:
        token = stack.pop()
        kind = token["type"]

        if kind in {"image", "link"}:
            url = token.get("attrs", {}).get("url")
            if isinstance(url, str):
                result.append((url, kind == "image"))

            if kind == "image":
                # alt 文本里的语法不是另一张展示图片。
                continue

        elif kind in {"inline_html", "block_html"}:
            html = _HtmlReferences()
            html.feed(token["raw"])
            result.extend(html.references)

        stack.extend(
            reversed(token.get("children", []))
        )

    return result


def _zip_path(value: str) -> str:
    """规范包内路径，不允许绝对路径、盘符或目录越界。"""
    raw = value.replace("\\", "/")

    if (
        "\x00" in raw
        or raw.startswith("/")
        or ":" in raw.split("/")[0]
    ):
        raise ImageBundleError("结果包路径不安全")

    normalized = posixpath.normpath(raw)
    if (
        normalized in {".", ".."}
        or normalized.startswith("../")
    ):
        raise ImageBundleError("路径超出结果包")

    return normalized


def _read_limited(
    archive: ZipFile,
    entry: ZipInfo,
    limit: int,
) -> bytes:
    """预检查大小，再限制实际读取量，不提取到磁盘。"""
    if entry.flag_bits & 1:
        raise ImageBundleError("不支持加密结果包")

    if entry.compress_type not in {
        ZIP_STORED, ZIP_DEFLATED,
    }:
        raise ImageBundleError("不支持该 ZIP 压缩方式")

    if entry.file_size > limit:
        raise ImageBundleError(
            "结果内容超过本轮资源上限"
        )

    with archive.open(entry) as stream:
        data = stream.read(limit + 1)

    if len(data) > limit:
        raise ImageBundleError(
            "结果内容超过本轮资源上限"
        )

    return data


def read_image_bundle(data: bytes) -> ImageBundle:
    """读取 full.md 和引用图片，不发网络请求或写业务数据。

    支持 Markdown 图片、图片链接及 HTML img.src/a.href。
    外部 URL 不下载，未引用的包内图片不读取。
    """
    if len(data) > MAX_ZIP_BYTES:
        raise ImageBundleError("结果 ZIP 超过 20 MiB")

    try:
        with ZipFile(BytesIO(data)) as archive:
            entries = archive.infolist()
            if len(entries) > 2000:
                raise ImageBundleError("结果包条目过多")

            by_path: dict[str, ZipInfo] = {}
            for entry in entries:
                if entry.is_dir():
                    continue

                path = _zip_path(entry.orig_filename)
                if path in by_path:
                    raise ImageBundleError(
                        "结果包存在重复规范路径"
                    )
                by_path[path] = entry

            md_paths = [
                path
                for path in by_path
                if PurePosixPath(path).name.lower() == "full.md"
            ]
            if len(md_paths) != 1:
                raise ImageBundleError(
                    "结果包必须包含唯一 full.md"
                )

            md_path = md_paths[0]
            markdown = _read_limited(
                archive,
                by_path[md_path],
                MAX_MARKDOWN_BYTES,
            ).decode("utf-8-sig")

            if not markdown.strip():
                raise ImageBundleError("正文为空")

            grouped: dict[str, dict[str, None]] = {}
            reference_count = 0

            for url, required_image in _references(markdown):
                try:
                    parts = urlsplit(url.replace("\\", "/"))
                except ValueError:
                    raise ImageBundleError(
                        "图片引用地址无效"
                    ) from None

                path_part = unquote(parts.path)

                # 只处理包内相对引用，不请求外部地址。
                if (
                    parts.scheme
                    or parts.netloc
                    or path_part.startswith("/")
                ):
                    continue

                mime = IMAGE_TYPES.get(
                    PurePosixPath(path_part).suffix.lower()
                )
                if mime is None:
                    if required_image:
                        raise ImageBundleError(
                            "包内图片格式不支持或地址为空"
                        )
                    continue

                target = _zip_path(
                    posixpath.join(
                        posixpath.dirname(md_path),
                        path_part,
                    )
                )
                if target not in by_path:
                    raise ImageBundleError(
                        "正文引用的图片不在结果包中"
                    )

                urls = grouped.setdefault(target, {})
                if url not in urls:
                    reference_count += 1
                    if reference_count > 1024:
                        raise ImageBundleError(
                            "图片引用数量过多"
                        )
                    urls[url] = None

                if len(grouped) > MAX_IMAGES:
                    raise ImageBundleError(
                        "引用图片超过本轮 32 张上限"
                    )

            images: list[ParsedImage] = []
            total = 0

            for path, urls in grouped.items():
                limit = min(
                    MAX_IMAGE_BYTES,
                    MAX_TOTAL_IMAGE_BYTES - total,
                )
                image = _read_limited(
                    archive, by_path[path], limit,
                )
                if not image:
                    raise ImageBundleError("引用图片为空")

                total += len(image)
                images.append(
                    ParsedImage(
                        path=path,
                        content_type=IMAGE_TYPES[
                            PurePosixPath(path).suffix.lower()
                        ],
                        data=image,
                        references=tuple(urls),
                    )
                )

            return ImageBundle(markdown, tuple(images))

    except (
        BadZipFile,
        UnicodeDecodeError,
        zlib.error,
        RuntimeError,
        EOFError,
    ):
        raise ImageBundleError(
            "无法读取 ZIP、正文编码或压缩数据"
        ) from None
