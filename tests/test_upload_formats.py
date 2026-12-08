import json
import unittest
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from zipfile import ZipFile, ZIP_DEFLATED

import httpx
from fastapi import FastAPI
from app.api.auth import get_current_user
from app.core.security import Principal, ADMIN

from app.api.documents import router
from app.core.config import Settings
from app.core.db import get_db
from app.core.mongo import get_document_content_repository
from app.parsers.file import parse_uploaded_file, FileParseError
from app.parsers.formats import (
    MINERU_CONTENT_TYPES, LOCAL_CONTENT_TYPES, IMAGE_EXTENSIONS,
)
from app.parsers.mineru import MineruClient, MineruError, MAX_FILE_BYTES
from app.parsers.upload_source import UploadSource
from app.repositories.document_content import DocumentContentRepository
import app.services.document as document_service


def result_zip(with_image=False):
    """构造云响应替身，验证真实结果读取及图片保存，不发网络请求。"""
    result = BytesIO()
    with ZipFile(result, "w", compression=ZIP_DEFLATED) as archive:
        content = "# Converted\n"
        if with_image:
            content += "\n![logo](images/logo.png)\n"
            archive.writestr("images/logo.png", b"mock image bytes")
        archive.writestr("full.md", content)
    return result.getvalue()


class CloudProbe:
    """模拟单文件云协议，保存请求以检验参数与凭据分离。"""

    def __init__(self, with_image=False):
        self.requests = []
        self.data_id = None
        self.payload = None
        self.output = result_zip(with_image)

    async def handle(self, request):
        self.requests.append(request)
        if request.url.host == "api.test.invalid":
            if request.method == "POST":
                self.payload = json.loads(request.content)
                self.data_id = self.payload["files"][0]["data_id"]
                return httpx.Response(200, json={
                    "code": 0,
                    "data": {
                        "batch_id": "test-batch",
                        "file_urls": ["https://upload.test.invalid/file"],
                    },
                })
            return httpx.Response(200, json={
                "code": 0,
                "data": {"extract_result": [{
                    "data_id": self.data_id,
                    "state": "done",
                    "full_zip_url": "https://cdn.test.invalid/result.zip",
                }]},
            })
        # Token 仅发送到 API，上传仍使用原始字节。
        assert "authorization" not in request.headers
        if request.method == "PUT":
            assert "content-type" not in request.headers
            return httpx.Response(200)
        return httpx.Response(200, content=self.output)


def make_settings():
    return Settings(
        _env_file=None,
        mongo_uri="mongodb://localhost:27017",
        mineru_api_base="https://api.test.invalid",
        mineru_api_token="test-token",
    )


class UploadFormatTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_remote_formats_share_protocol_and_set_ocr(self):
        """扩展名仅改变分流参数，十四种格式共用同一协议。"""
        for extension, mime in MINERU_CONTENT_TYPES.items():
            with self.subTest(extension=extension):
                probe = CloudProbe()
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(probe.handle),
                ) as http:
                    client = MineruClient(make_settings(), http)
                    result = await parse_uploaded_file(
                        "folder\\sample." + extension.upper(),
                        b"file fixture", client,
                    )
                self.assertEqual(result.extension, extension)
                self.assertEqual(result.content_type, mime)
                self.assertEqual(result.title, "sample")
                self.assertEqual(result.content, "# Converted\n")
                self.assertEqual(result.file_size, len(b"file fixture"))
                self.assertEqual(
                    probe.payload["files"][0]["is_ocr"],
                    extension in IMAGE_EXTENSIONS,
                )
                self.assertEqual(len(probe.requests), 4)

    async def test_local_formats_do_not_call_cloud_and_preserve_bom_size(self):
        """本地读取仍移除BOM但保留原字节大小，不消耗云解析。"""
        client = SimpleNamespace(parse_file=AsyncMock())
        for extension, mime in LOCAL_CONTENT_TYPES.items():
            with self.subTest(extension=extension):
                result = await parse_uploaded_file(
                    "sample." + extension, b"\xef\xbb\xbfhello", client,
                )
                self.assertEqual(result.content, "hello")
                self.assertEqual(result.file_size, 8)
                self.assertEqual(result.content_type, mime)
        client.parse_file.assert_not_awaited()

    async def test_unsupported_format_does_not_submit_cloud_job(self):
        probe = CloudProbe()
        async with httpx.AsyncClient(transport=httpx.MockTransport(probe.handle)) as http:
            client = MineruClient(make_settings(), http)
            with self.assertRaises(FileParseError):
                await parse_uploaded_file("sample.exe", b"data", client)
            with self.assertRaises(MineruError):
                await client.parse_file("sample.exe", b"data")
        self.assertEqual(probe.requests, [])

    async def test_empty_or_large_input_does_not_submit_cloud_job(self):
        probe = CloudProbe()
        async with httpx.AsyncClient(transport=httpx.MockTransport(probe.handle)) as http:
            client = MineruClient(make_settings(), http)
            for data in (b"", UploadSource(BytesIO(), MAX_FILE_BYTES + 1)):
                with self.subTest(size=len(data)):
                    with self.assertRaises(MineruError):
                        await client.parse_file("sample.xlsx", data)
        self.assertEqual(probe.requests, [])

    async def test_pdf_compatibility_method_keeps_pdf_only_contract(self):
        probe = CloudProbe()
        async with httpx.AsyncClient(transport=httpx.MockTransport(probe.handle)) as http:
            client = MineruClient(make_settings(), http)
            with self.assertRaises(MineruError):
                await client.parse_pdf("sample.docx", b"data")
            result = await client.parse_pdf("sample.PDF", b"data")
        self.assertEqual(result.markdown, "# Converted\n")

    async def test_image_pipeline_saves_source_and_binding_through_real_route(self):
        """真实路由/解析/资源准备/创建编排，只有云和数据库传输替身。"""
        probe = CloudProbe(with_image=True)
        writes = []
        uploads = []

        async def upload(data, *, filename, content_type):
            uploads.append((b"".join([chunk async for chunk in data.chunks()]) if isinstance(data, UploadSource) else data, filename, content_type))
            return "documents/test/logo.png" if content_type == "image/png" else "documents/test/original.docx"

        async def insert(document):
            writes.append(document)
            return SimpleNamespace(inserted_id="test-content-id")

        storage = SimpleNamespace(
            bucket="private",
            upload_bytes=AsyncMock(side_effect=upload),
            create_download_url=AsyncMock(return_value="https://download.test.invalid/original"),
            client=SimpleNamespace(meta=SimpleNamespace(endpoint_url="http://storage.test.invalid")),
        )
        repository = DocumentContentRepository(
            SimpleNamespace(insert_one=AsyncMock(side_effect=insert)),
        )

        async def database():
            yield SimpleNamespace()
        async def content_repository():
            return repository
        async def save_metadata(db, document, **kwargs):
            return document

        async with httpx.AsyncClient(transport=httpx.MockTransport(probe.handle)) as cloud:
            app = FastAPI()
            app.include_router(router)
            app.dependency_overrides[get_current_user] = lambda: Principal(999, "tester", None, (ADMIN,), "internal-test")
            app.state.object_storage = storage
            app.state.mineru_client = MineruClient(make_settings(), cloud)
            app.dependency_overrides[get_db] = database
            app.dependency_overrides[get_document_content_repository] = content_repository
            with patch.object(document_service, "next_snowflake_id_async", new=AsyncMock(return_value=380558659203108864)), patch.object(document_service, "save_document_metadata", new=AsyncMock(side_effect=save_metadata)):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test",
                ) as api:
                    response = await api.post(
                        "/documents/upload/parse",
                        files={"file": ("sample.docx", b"office file bytes", "application/octet-stream")},
                        data={"isPublic": "false", "tags": "format-test"},
                    )
        self.assertEqual(response.status_code, 201, response.text)
        body = response.json()
        self.assertEqual(body["documentId"], "380558659203108864")
        self.assertEqual(body["fileExtension"], "docx")
        self.assertEqual(len(uploads), 2)
        self.assertEqual(uploads[0][2], "image/png")
        self.assertEqual(uploads[1][0], b"office file bytes")
        self.assertEqual(uploads[1][2], MINERU_CONTENT_TYPES["docx"])
        self.assertEqual(len(writes), 1)
        stored = writes[0]
        self.assertEqual(len(stored["image_assets"]), 1)
        asset = stored["image_assets"][0]
        self.assertIn("asset://" + asset["id"], stored["content"])
        self.assertNotIn("X-Amz-Signature", stored["content"])
        self.assertEqual(stored["documentId"], body["documentId"])
        self.assertEqual(stored["contentLength"], body["contentLength"])


if __name__ == "__main__":
    unittest.main()
