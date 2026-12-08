import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from html import escape
from html.parser import HTMLParser
from uuid import uuid4

import mistune
from mistune.plugins.math import math_in_list, math_in_quote
from mistune.renderers.markdown import MarkdownRenderer
from pydantic import ValidationError

from app.parsers.image_bundle import ParsedImage
from app.schemas.image_asset import ImageAsset
from app.storage.s3 import S3Storage
from urllib.parse import urlsplit, unquote, parse_qs
from pathlib import PurePosixPath
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)
MAX_SOURCE_BYTES = 4 * 1024 * 1024


class ImageAssetError(ValueError):
    """源正文的图片引用不符合当前文档绑定。"""


class ImageAssetBindingError(RuntimeError):
    """已保存的图片绑定损坏或与文档关系不符。"""

class ImageSigningError(RuntimeError):
    """绑定有效，但生成展示用图片签名失败。"""


async def render_image_assets(
    content: str,
    assets: Sequence[ImageAsset],
    storage: S3Storage,
) -> str:
    """生成展示正文，不写数据库，不修改源字符串。

    Args:
        content: 数据库源正文。
        assets: 当前文档的服务端图片绑定。
        storage: 共享 S3 客户端。
    """
    try:
        validate_asset_references(content, assets)
    except ImageAssetError:
        raise ImageAssetBindingError(
            "已保存正文的图片引用无效"
        ) from None

    if "asset:" not in content.lower():
        return content

    needed = {}

    def collect(url: str) -> str:
        if url.startswith("asset://"):
            needed[url.removeprefix("asset://")] = None
        return url

    # 先验证并收集，避免遇到未知 ID 后才发现已生成部分签名。
    rewrite_image_urls(content, collect)

    by_id = {asset.id: asset for asset in assets}
    urls = {}

    try:
        for asset_id in needed:
            asset = by_id[asset_id]
            urls["asset://" + asset_id] = (
                await storage.create_download_url(
                    asset.key,
                    bucket=asset.bucket,
                    disposition="inline",
                )
            )
    except (BotoCoreError, ClientError):
        raise ImageSigningError(
            "图片签名暂时不可用"
        ) from None

    return rewrite_image_urls(
        content,
        lambda url: urls.get(url, url),
    )


def normalize_image_source(
    content: str,
    assets: Sequence[ImageAsset],
    storage: S3Storage,
) -> str:
    """把当前文档的图片展示 URL 还原为资源 ID。

    只按本文件绑定及可信 S3 端点匹配。
    不下载传入 URL，也不依据它授予读取权限。
    """
    endpoint = urlsplit(getattr(storage, "signer", storage.client).meta.endpoint_url)
    origin = (
        endpoint.scheme,
        endpoint.hostname,
        endpoint.port,
    )
    by_path = {
        (
            endpoint.path.rstrip("/")
            + "/" + asset.bucket + "/" + asset.key
        ): "asset://" + asset.id
        for asset in assets
    }

    def replace(url: str) -> str:
        if url.lower().startswith("asset:"):
            return url

        try:
            parts = urlsplit(url)
            current = (
                parts.scheme,
                parts.hostname,
                parts.port,
            )
        except ValueError:
            return url

        if current != origin:
            return url

        path = unquote(parts.path)
        if path in by_path:
            return by_path[path]

        signed = any(
            key.lower() == "x-amz-signature"
            for key in parse_qs(parts.query)
        )
        image_extension = (
            PurePosixPath(path).suffix.lower()
            in {".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp"}
        )

        if signed and image_extension:
            raise ImageAssetError(
                "临时图片地址不属于当前文档绑定"
            )

        return url

    source = rewrite_image_urls(content, replace)
    validate_asset_references(source, assets)
    return source

def load_bound_assets(
    body: dict,
    document_id: int,
) -> tuple[ImageAsset, ...]:
    """读取当前文档绑定，兼容旧文档缺少字段。"""
    raw = body.get("image_assets")
    if raw is None:
        return ()

    if not isinstance(raw, list):
        raise ImageAssetBindingError("图片绑定格式无效")
    if not raw:
        return ()

    if body.get("documentId") != str(document_id):
        raise ImageAssetBindingError(
            "正文图片绑定与文档不匹配"
        )

    try:
        assets = tuple(
            ImageAsset.model_validate(item)
            for item in raw
        )
    except ValidationError:
        raise ImageAssetBindingError(
            "图片绑定数据校验失败"
        ) from None

    if len({asset.id for asset in assets}) != len(assets):
        raise ImageAssetBindingError(
            "已保存图片资源 ID 重复"
        )

    return assets


@dataclass
class PreparedImages:
    """可以保存的源正文和服务端图片绑定。"""

    content: str
    assets: tuple[ImageAsset, ...]


class _SourceRenderer(MarkdownRenderer):
    """复用 Markdown 输出，补充数学与脚注。"""

    def inline_math(self, token, state):
        return "$" + token["raw"] + "$"

    def block_math(self, token, state):
        return "$$\n" + token["raw"] + "\n$$\n\n"

    def footnote_ref(self, token, state):
        return "[^" + token["raw"] + "]"

    def footnotes(self, token, state):
        return self.render_children(token, state)

    def footnote_item(self, token, state):
        text = self.render_children(
            token, state,
        ).rstrip("\n")
        first, *rest = text.split("\n")
        return (
            "[^" + token["attrs"]["key"] + "]: " + first
            + "".join("\n    " + line for line in rest)
            + "\n\n"
        )


class _HtmlMapper(HTMLParser):
    """仅修改真实标签地址，保留其余 HTML。"""

    def __init__(
        self,
        source: str,
        replace_url: Callable[[str], str],
    ):
        super().__init__(convert_charrefs=True)
        self.source = source
        self.replace_url = replace_url
        self.changes = []
        self.offsets = [0]

        for line in source.splitlines(keepends=True):
            self.offsets.append(
                self.offsets[-1] + len(line)
            )

    def handle_starttag(self, tag, attrs):
        key = {"img": "src", "a": "href"}.get(tag)
        if key is None:
            return

        values = [
            value for name, value in attrs
            if name == key
        ]
        if len(values) > 1:
            raise ImageAssetError(
                "图片标签包含重复地址属性"
            )
        if not values or values[0] is None:
            return

        old_url = values[0]
        new_url = self.replace_url(old_url)
        if new_url == old_url:
            return

        raw = self.get_starttag_text()
        fields = [
            name if value is None else (
                name + '="'
                + escape(
                    new_url if name == key else value,
                    quote=True,
                )
                + '"'
            )
            for name, value in attrs
        ]
        ending = "/>" if raw.rstrip().endswith("/>") else ">"
        replacement = (
            "<" + tag
            + (" " + " ".join(fields) if fields else "")
            + ending
        )

        line, column = self.getpos()
        start = self.offsets[line - 1] + column
        self.changes.append(
            (start, start + len(raw), replacement)
        )

    def rewritten(self) -> str:
        self.feed(self.source)
        result = self.source

        # 从后往前改，前面的字符位置不会被后面的修改影响。
        for start, end, replacement in reversed(self.changes):
            result = (
                result[:start] + replacement + result[end:]
            )

        return result


def rewrite_image_urls(
    content: str,
    replace_url: Callable[[str], str],
) -> str:
    """按节点改写，不替换代码或普通文本中的路径。"""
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
    tokens, state = parser.parse(content)
    stack = list(reversed(tokens))
    changed = False

    while stack:
        token = stack.pop()
        kind = token["type"]

        if kind in {"image", "link"}:
            attrs = token.get("attrs", {})
            old = attrs.get("url")
            if isinstance(old, str):
                new = replace_url(old)
                if new != old:
                    attrs["url"] = new

                    # 引用式链接还要修改对应的定义。
                    label = token.get("ref")
                    if label:
                        state.env["ref_links"][label]["url"] = new

                    changed = True

            if kind == "image":
                continue

        elif kind in {"inline_html", "block_html"}:
            old = token["raw"]
            new = _HtmlMapper(old, replace_url).rewritten()
            token["raw"] = new
            changed = changed or new != old

        stack.extend(
            reversed(token.get("children", []))
        )

    if not changed:
        return content

    return _SourceRenderer()(tokens, state)


def validate_asset_references(
    content: str,
    assets: Sequence[ImageAsset] = (),
) -> None:
    """验证内部资源 ID 属于当前绑定，不发请求。"""
    ids = {asset.id for asset in assets}

    if assets and len(content.encode("utf-8")) > MAX_SOURCE_BYTES:
        raise ImageAssetError("图片源正文超过 4 MiB")
    if len(ids) != len(assets):
        raise ImageAssetError("图片资源 ID 重复")

    def check(url: str) -> str:
        if url.lower().startswith("asset:"):
            match = re.fullmatch(
                r"asset://([0-9a-f]{32})", url,
            )
            if match is None or match.group(1) not in ids:
                raise ImageAssetError(
                    "图片资源 ID 不属于当前文档"
                )
        return url

    if "asset:" in content.lower():
        rewrite_image_urls(content, check)


async def prepare_image_assets(
    content: str,
    images: Sequence[ParsedImage],
    storage: S3Storage,
) -> PreparedImages:
    """上传引用图片，返回稳定源文和绑定，不写数据库。"""
    by_ref = {}
    by_path = {}

    for image in images:
        if image.path in by_path:
            raise ImageAssetError("待上传图片路径重复")

        by_path[image.path] = image
        for reference in image.references:
            if (
                reference in by_ref
                and by_ref[reference] != image.path
            ):
                raise ImageAssetError(
                    "同一引用对应了不同图片"
                )
            by_ref[reference] = image.path

    used = set()

    def preview(url: str) -> str:
        if url.lower().startswith("asset:"):
            raise ImageAssetError(
                "上传源中不能自行指定内部图片资源 ID"
            )
        if url in by_ref:
            used.add(by_ref[url])
            return "asset://" + "0" * 32
        return url

    # 先验证改写能力和输出大小，再产生对象存储写入。
    preview_content = rewrite_image_urls(content, preview)
    if len(preview_content.encode("utf-8")) > MAX_SOURCE_BYTES:
        raise ImageAssetError("图片源正文超过 4 MiB")

    assets = []
    mapping = {}
    uploaded_keys = []

    try:
        for path, image in by_path.items():
            if path not in used:
                continue

            key = await storage.upload_bytes(
                image.data,
                filename=image.filename,
                content_type=image.content_type,
            )
            uploaded_keys.append(key)

            asset = ImageAsset(
                id=uuid4().hex,
                bucket=storage.bucket,
                key=key,
                content_type=image.content_type,
            )
            assets.append(asset)

            for reference in image.references:
                mapping[reference] = "asset://" + asset.id

        source = rewrite_image_urls(
            content,
            lambda url: mapping.get(url, url),
        )
        validate_asset_references(source, assets)

        return PreparedImages(source, tuple(assets))

    except Exception:
        logger.exception(
            "Image preparation failed: bucket=%s uploaded_keys=%s",
            storage.bucket,
            uploaded_keys,
        )
        raise
