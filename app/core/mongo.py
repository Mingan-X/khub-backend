from fastapi import Request
from pymongo.asynchronous.database import AsyncDatabase
from app.repositories.document_content import DocumentContentRepository

async def get_mongo_db(request: Request) -> AsyncDatabase:
    """取得应用启动时准备好的共享Mongo数据库句柄。

    不在每个请求中创建客户端，也不在这里执行查询。
    后续路由取得句柄后，再await具体数据库操作。
    """
    return request.app.state.mongo_db

async def get_document_content_repository(
    request: Request,
) -> DocumentContentRepository:
    """取得应用启动时创建的共享正文仓储。

    这里只读取 app.state，不创建 Mongo 客户端，
    也不在依赖函数中执行数据库查询。
    """
    return request.app.state.document_content_repository
