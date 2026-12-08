import asyncio
import re
from datetime import UTC, datetime
from pathlib import PurePosixPath
from uuid import uuid4
from typing import Literal
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from app.core.config import Settings
from app.parsers.upload_source import UploadSource, file_work


class S3Storage:
    """通过工作线程调用 boto3，操作 S3 兼容存储。

    每个应用进程创建一个实例，不跨进程共享。
    调用方负责在结束时 await close()。
    """

    def __init__(self, config: Settings) -> None:
        """构造客户端；不在这里检查或创建 bucket。"""
        self.bucket = config.rustfs_bucket
        self.region = config.rustfs_region
        self.download_ttl = config.rustfs_download_ttl

        session = boto3.session.Session()
        options = dict(
            region_name=self.region,
            aws_access_key_id=config.rustfs_access_key,
            aws_secret_access_key=(
                config.rustfs_secret_key.get_secret_value()
            ),
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=3,
                read_timeout=10,
                retries={
                    "mode": "standard",
                    "total_max_attempts": 3,
                },
            ),
        )

        self.client = session.client("s3", endpoint_url=config.rustfs_endpoint, **options)
        self.signer = self.client if not config.rustfs_public_endpoint else session.client(
            "s3", endpoint_url=config.rustfs_public_endpoint, **options
        )

    async def ensure_bucket(self) -> None:
        """检查 bucket，仅在明确不存在时创建。"""
        try:
            await asyncio.to_thread(
                self.client.head_bucket,
                Bucket=self.bucket,
            )
            return
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code not in {"404", "NoSuchBucket", "NotFound"}:
                raise

        options = {"Bucket": self.bucket}
        if self.region != "us-east-1":
            options["CreateBucketConfiguration"] = {
                "LocationConstraint": self.region,
            }

        try:
            await asyncio.to_thread(
                self.client.create_bucket,
                **options,
            )
        except ClientError as exc:
            # 只接受“这个 bucket 已由本账号拥有”的并发创建结果。
            code = exc.response.get("Error", {}).get("Code")
            if code != "BucketAlreadyOwnedByYou":
                raise

    async def upload_bytes(
        self,
        data: bytes | UploadSource,
        *,
        filename: str,
        content_type: str = "application/octet-stream",
    ) -> str:
        """保存原始字节，返回稳定的对象 key。

        文件名只用于提取安全扩展名，主体用 UUID 防止同名覆盖。
        大小和内容校验由上传业务层负责。
        """
        extension = PurePosixPath(
            filename.replace("\\", "/")
        ).suffix.lower()

        if re.fullmatch(r"\.[a-z0-9]{1,10}", extension) is None:
            extension = ""

        day = datetime.now(UTC).strftime("%Y/%m/%d")
        key = f"documents/{day}/{uuid4().hex}{extension}"

        if isinstance(data, UploadSource):
            await file_work(data.file.seek, 0)
        await file_work(
            self.client.put_object,
            Bucket=self.bucket,
            Key=key,
            Body=data.file if isinstance(data, UploadSource) else data,
            ContentLength=len(data),
            ContentType=content_type,
        )

        return key

    async def create_download_url(
        self,
        key: str,
        *,
        bucket: str | None = None,
        disposition: Literal["attachment", "inline"] = "attachment",
    ) -> str:
        """生成限时链接，图片可指定 inline。

        bucket 使用已保存的绑定，避免配置换桶后签错旧对象。
        默认保持原文件 attachment 下载行为。
        此方法不检查对象是否存在。
        """
        if disposition not in {"attachment", "inline"}:
            raise ValueError("unsupported content disposition")

        return await asyncio.to_thread(
            self.signer.generate_presigned_url,
            "get_object",
            Params={
                "Bucket": self.bucket if bucket is None else bucket,
                "Key": key,
                "ResponseContentDisposition": disposition,
            },
            ExpiresIn=self.download_ttl,
            HttpMethod="GET",
        )

    async def close(self) -> None:
        """关闭客户端连接池，应在所有存储调用结束后执行。"""
        if self.signer is not self.client:
            await asyncio.to_thread(self.signer.close)
        await asyncio.to_thread(self.client.close)
