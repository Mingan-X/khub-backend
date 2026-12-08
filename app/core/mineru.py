from fastapi import Request

from app.parsers.mineru import MineruClient


async def get_mineru_client(request: Request) -> MineruClient:
    """取得启动时准备的共享解析客户端，不发网络请求。"""
    return request.app.state.mineru_client
