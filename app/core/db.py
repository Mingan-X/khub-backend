from collections.abc import AsyncGenerator  # 异步生成器类型

from sqlalchemy.ext.asyncio import (
    AsyncSession,  # 异步会话类型
    async_sessionmaker,  # 异步会话工厂器
    create_async_engine,  # 异步数据库引擎创建函数
)

from app.core.config import settings  # 导入配置模块
# 创建一个异步数据库引擎对象，用于连接数据库服务器
engine = create_async_engine(
    settings.database_url,  # 数据库连接URL
    echo=settings.debug,  # 打印SQL语句
    hide_parameters=True,  # 即使调试 SQL，也不打印哈希、会话编号或其他绑定数据。
    pool_pre_ping=True,  # 检查数据库连接是否有效
    connect_args={
        "server_settings": {
            "timezone": "Asia/Shanghai"  # 设置数据库时区为上海时间
        }
    },
)

SessionLocal = async_sessionmaker(
    engine,
    class_=AsyncSession,  # 异步会话类型是AsyncSession，用于异步数据库操作
    expire_on_commit=False,
    info={"document_revisions": True},
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with SessionLocal() as session:
        yield session
