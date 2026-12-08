from threading import Lock
from time import monotonic, sleep
import asyncio

from snowflake import SnowflakeGenerator

from app.core.config import settings

_generator = SnowflakeGenerator(
    settings.snowflake_worker_id,
    epoch=settings.snowflake_offset,
)
_lock = Lock()

_WAIT_TIMEOUT_SECONDS = 0.050  # 50ms 最大等待时间
_RETRY_INTERVAL_SECONDS = 0.001  # 1ms 重试间隔时间


def next_snowflake_id() -> int:
    """在等待预算内取得整数 ID，超时则抛异常。"""
    deadline = monotonic() + _WAIT_TIMEOUT_SECONDS

    while True:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("Timed out waiting for a Snowflake ID")

        acquired = _lock.acquire(timeout=remaining) # 锁空闲就立即拿到；锁被占用，就最多等剩余的时间
        if not acquired:
            raise TimeoutError("Timed out waiting for a Snowflake ID")

        try:
            # 等锁可能耗尽预算，获得锁后再次检查
            if monotonic() >= deadline:
                raise TimeoutError("Timed out waiting for a Snowflake ID")

            result = next(_generator) # 序列耗尽或时间回拨时返回 None

            if result is not None:  # 本次成功取得 ID
                return result
        finally:
            _lock.release()

        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("Timed out waiting for a Snowflake ID")

        sleep(min(_RETRY_INTERVAL_SECONDS, remaining))

async def next_snowflake_id_async() -> int:
    """在线程中取号，避免同步等待阻塞事件循环。"""
    return await asyncio.to_thread(next_snowflake_id)
