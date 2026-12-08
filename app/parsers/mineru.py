import asyncio
import logging
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import httpx

from app.core.config import Settings
from app.parsers.formats import IMAGE_EXTENSIONS, MINERU_CONTENT_TYPES
from app.parsers.upload_source import CLOUD_FILE_BYTES, UploadSource
from app.parsers.image_bundle import (
    ImageBundleError,
    ParsedImage,
    read_image_bundle,
)

logger = logging.getLogger(__name__)

# V20云原文件入口额度；结果ZIP和图片仍有独立限制。
MAX_FILE_BYTES = CLOUD_FILE_BYTES
# 兼容已有PDF调用方的名称。
MAX_PDF_BYTES = MAX_FILE_BYTES
MAX_ZIP_BYTES = 20 * 1024 * 1024


class MineruError(RuntimeError):
    """MinerU 调用、任务或结果包不满足本轮解析要求。"""


@dataclass
class MineruTextResult:
    """正文和真正被引用的图片，尚未写入对象存储。"""

    batch_id: str
    """MinerU 批次 ID。"""

    markdown: str
    """保留原内容的 Markdown 正文。"""

    images: tuple[ParsedImage, ...]
    """含原始字节、类型和引用地址的图片集合。"""

    @property
    def image_paths(self) -> tuple[str, ...]:
        """兼容旧读取方式，只返回真正被引用的图片路径。"""
        return tuple(image.path for image in self.images)


class MineruClient:
    """通过共享异步 HTTP 客户端解析 PDF、Office 和图片。

    调用方负责客户端生命周期。
    默认客户端不得设置认证信息，Token 只放在单次 API 请求中。
    """

    def __init__(self, config: Settings, client: httpx.AsyncClient) -> None:
        """保存配置和共享客户端，不发送请求。"""
        if "authorization" in client.headers or client.auth is not None:
            raise ValueError("请把 Token 放在单次 API 请求中")

        self.config = config
        self.client = client

    @staticmethod
    def _https_url(value: Any) -> str:
        """校验服务返回的地址，保留原字符串以免破坏签名。"""
        if isinstance(value, str):
            try:
                parts = urlsplit(value)
                if (
                    parts.scheme == "https"
                    and parts.hostname
                    and parts.username is None
                    and parts.password is None
                ):
                    return value
            except ValueError:
                pass

        raise MineruError("MinerU 返回的地址不是有效 HTTPS URL")

    async def parse_pdf(self, filename: str, data: bytes) -> MineruTextResult:
        """兼容旧的 PDF 专用调用，复用统一云解析流程。"""
        name = PurePosixPath(filename.replace("\\", "/")).name
        if PurePosixPath(name).suffix.lower() != ".pdf":
            raise MineruError("parse_pdf 仅接收 PDF")
        return await self.parse_file(name, data)

    async def parse_file(self, filename: str, data: bytes | UploadSource) -> MineruTextResult:
        """上传支持的文件，等待完成并返回正文和引用图片。

        Args:
            filename: 文件名称；只取末段，不读取该路径。
            data: 原文件字节。

        Raises:
            MineruError: 输入、接口、任务、超时或结果包错误。
        """
        name = PurePosixPath(filename.replace("\\", "/")).name

        extension = PurePosixPath(name).suffix.lower().removeprefix(".")
        if extension not in MINERU_CONTENT_TYPES:
            raise MineruError("MinerU 不支持该文件扩展名")

        if not data or len(data) > MAX_FILE_BYTES:
            raise MineruError("文件必须非空且不超过 200 MiB")

        token = self.config.mineru_api_token
        if token is None or not token.get_secret_value().strip():
            raise MineruError("未配置 MinerU Token")

        data_id = uuid4().hex

        try:
            created = await self._api_data(
                "POST",
                "/api/v4/file-urls/batch",
                {
                    "files": [
                        {
                            "name": name,
                            "data_id": data_id,
                            "is_ocr": extension in IMAGE_EXTENSIONS,
                        }
                    ],
                    "model_version": self.config.mineru_model_version,
                    "language": self.config.mineru_language,
                    "enable_formula": self.config.mineru_enable_formula,
                    "enable_table": self.config.mineru_enable_table,
                },
            )

            batch_id = created.get("batch_id")
            urls = created.get("file_urls")

            if not isinstance(batch_id, str) or not batch_id.strip():
                raise MineruError("MinerU 未返回有效 batch_id")

            if not isinstance(urls, list) or len(urls) != 1:
                raise MineruError("MinerU 未返回单文件上传地址")

            # bytes 用 content 发送；不添加 Token 或 Content-Type。
            uploaded = await self.client.put(
                self._https_url(urls[0]),
                content=data.chunks() if isinstance(data, UploadSource) else data,
                headers={"Content-Length": str(len(data))},
                timeout=120.0,
                follow_redirects=False,
            )
            if not uploaded.is_success:
                raise MineruError(
                    f"上传文件失败：HTTP {uploaded.status_code}"
                )

            # 此预算仅覆盖轮询，包含查询请求和间隔等待。
            async with asyncio.timeout(
                self.config.mineru_poll_timeout_seconds
            ):
                zip_url = await self._wait_result(batch_id, data_id)

            zip_bytes = await self._download_zip(zip_url)

            # 解压和解码是同步工作，交给工作线程。
            markdown, images = await asyncio.to_thread(
                self._read_zip,
                zip_bytes,
            )

            return MineruTextResult(batch_id, markdown, images)

        except httpx.RequestError as exc:
            # 原异常可能含完整签名地址，避免在错误输出中暴露。
            raise MineruError(
                f"MinerU 网络请求失败：{type(exc).__name__}"
            ) from None
        except TimeoutError:
            raise MineruError(
                "MinerU 轮询超过配置的等待预算"
            ) from None

    async def _api_data(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """请求 MinerU API，分别检查 HTTP 状态和业务 code。"""
        token = self.config.mineru_api_token
        assert token is not None

        base = self._https_url(
            self.config.mineru_api_base.rstrip("/")
        )
        response = await self.client.request(
            method,
            base + path,
            headers={
                "Authorization": (
                    f"Bearer {token.get_secret_value().strip()}"
                )
            },
            json=payload,
            follow_redirects=False,
        )

        if not response.is_success:
            raise MineruError(
                f"MinerU API 失败：HTTP {response.status_code}"
            )

        try:
            body = response.json()
        except ValueError:
            raise MineruError(
                "MinerU API 未返回有效 JSON"
            ) from None

        if not isinstance(body, dict) or body.get("code") != 0:
            code = body.get("code") if isinstance(body, dict) else None
            code_text = str(code) if isinstance(code, int) else "unknown"
            raise MineruError(
                f"MinerU API 返回业务失败：code={code_text}"
            )

        result = body.get("data")
        if not isinstance(result, dict):
            raise MineruError("MinerU API 缺少有效 data")

        return result

    async def _wait_result(self, batch_id: str, data_id: str) -> str:
        """轮询当前文件，done 返回结果包地址，failed 立即退出。"""
        last_state = None

        while True:
            result = await self._api_data(
                "GET",
                f"/api/v4/extract-results/batch/{batch_id}",
            )

            items = result.get("extract_result")
            if not isinstance(items, list):
                raise MineruError(
                    "MinerU 进度响应缺少 extract_result"
                )

            item = next(
                (
                    x
                    for x in items
                    if isinstance(x, dict)
                    and x.get("data_id") == data_id
                ),
                None,
            )

            if items and item is None:
                raise MineruError(
                    "解析记录与提交的 data_id 不匹配"
                )

            state = item.get("state") if item else "pending"

            if state != last_state:
                logger.info(
                    "MinerU state: batch_id=%s state=%s",
                    batch_id,
                    state,
                )
                last_state = state

            if state == "done":
                return self._https_url(item.get("full_zip_url"))

            if state == "failed":
                raise MineruError(
                    f"MinerU 解析失败：batch_id={batch_id}"
                )

            await asyncio.sleep(
                self.config.mineru_poll_interval_seconds
            )

    async def _download_zip(self, url: str) -> bytes:
        """流式下载结果包，边接收边限制总字节数。"""
        result = bytearray()

        async with self.client.stream(
            "GET",
            url,
            timeout=120.0,
            follow_redirects=False,
        ) as response:
            if not response.is_success:
                raise MineruError(
                    f"下载结果失败：HTTP {response.status_code}"
                )

            async for chunk in response.aiter_bytes():
                if len(result) + len(chunk) > MAX_ZIP_BYTES:
                    raise MineruError(
                        "结果压缩包超过本轮 20 MiB 上限"
                    )
                result.extend(chunk)

        return bytes(result)

    @staticmethod
    def _read_zip(
        data: bytes,
    ) -> tuple[str, tuple[ParsedImage, ...]]:
        """委托专用提取器读取正文和引用图片。"""
        try:
            bundle = read_image_bundle(data)
        except ImageBundleError as exc:
            raise MineruError(str(exc)) from exc

        return bundle.markdown, bundle.images
