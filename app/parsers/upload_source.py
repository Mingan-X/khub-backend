"""有界原文件读取；调用方持有临时文件并负责最终关闭。"""

import asyncio
from dataclasses import dataclass
from typing import BinaryIO

CLOUD_FILE_BYTES = 200 * 1024 * 1024
TEXT_FILE_BYTES = 4 * 1024 * 1024
TRANSFER_BYTES = 256 * 1024


async def file_work(function, *args, **kwargs):
    """取消时等线程退出，避免调用方关闭仍被 boto3/read 使用的文件。

    线程不能被 asyncio 强制终止。网络操作仍依赖底层超时；等待期间
    保留上传名额，不能误把取消后的后台工作视作已释放资源。
    """
    task = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    cancelled = False
    while True:
        try:
            result = await asyncio.shield(task)
            break
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            cancelled = True
        except BaseException:
            if cancelled:
                raise asyncio.CancelledError from None
            raise
    if cancelled:
        raise asyncio.CancelledError
    return result


@dataclass
class UploadSource:
    """已经校验大小的可寻址临时文件，不复制整个原文件到内存。"""

    file: BinaryIO
    size: int

    def __len__(self):
        return self.size

    @classmethod
    async def inspect(cls, file):
        """从实际文件测量长度，不信任客户端声明的 Content-Length。"""
        def measure():
            file.seek(0, 2)
            size = file.tell()
            file.seek(0)
            return size
        return cls(file, await file_work(measure))

    async def chunks(self):
        """每次PUT从头开始，精确发送校验过的字节数量。"""
        await file_work(self.file.seek, 0)
        remaining = self.size
        while remaining:
            block = await file_work(self.file.read, min(TRANSFER_BYTES, remaining))
            if not block:
                raise ValueError('上传临时文件长度发生变化')
            remaining -= len(block)
            yield block

    async def text_bytes(self):
        """文本原文最多4MiB，允许一次解码；云原文件使用chunks。"""
        if self.size > TEXT_FILE_BYTES:
            raise ValueError('TXT/MD 文件不能超过 4 MiB')
        await file_work(self.file.seek, 0)
        return await file_work(self.file.read, TEXT_FILE_BYTES + 1)
