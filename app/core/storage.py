from fastapi import Request

from app.storage.s3 import S3Storage


async def get_object_storage(request: Request) -> S3Storage:
    """取得启动时准备好的共享存储客户端，不执行网络请求。"""
    return request.app.state.object_storage
