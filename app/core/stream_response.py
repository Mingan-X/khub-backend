"""使用Starlette发送器和AnyIO取消组，把网络断开传播到在途Agent。"""

import anyio
from starlette.responses import StreamingResponse


class ChatStreamingResponse(StreamingResponse):
    """即使上游模型暂时无token，也监听disconnect；不等待下次send才取消。"""

    async def __call__(self, scope, receive, send):
        try:
            async with anyio.create_task_group() as group:
                async def run(function, *args):
                    try:
                        await function(*args)
                    finally:
                        group.cancel_scope.cancel()
                group.start_soon(run, self.listen_for_disconnect, receive)
                await run(self.stream_response, send)
        finally:
            if hasattr(self.body_iterator, "aclose"):
                with anyio.move_on_after(5, shield=True):
                    await self.body_iterator.aclose()
