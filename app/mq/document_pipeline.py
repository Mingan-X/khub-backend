"""将 RAG / Search / KG 编排器绑定到同一 RabbitMQ 手动确认边界。"""

import asyncio
import logging

from app.mq.messages import KgBuildMessage, ReindexMessage, SearchIndexMessage
from app.mq.rabbitmq import RabbitMQ
from app.pipeline.orchestrator import PipelineOrchestrator


logger = logging.getLogger(__name__)


class DocumentPipelineConsumer:
    """管理订阅和在途任务，业务结果由 RabbitMQ 决定 ACK/死信。

    计数只用于本进程健康观察，重启会清零，不是持久任务状态。
    """

    def __init__(self, rabbitmq: RabbitMQ, orchestrator: PipelineOrchestrator) -> None:
        self.rabbitmq = rabbitmq
        self.orchestrator = orchestrator
        self.tag: str | None = None
        self.search_tag: str | None = None
        self.kg_tag: str | None = None
        self.active: set[asyncio.Task] = set()
        self.completed = 0
        self.failed = 0
        self.search_completed = 0
        self.search_failed = 0
        self.kg_completed = 0
        self.kg_failed = 0

    async def start(self, *, rag: bool = True, search: bool = False, kg: bool = False) -> None:
        """按已启用的管线注册订阅；部分启动失败也取消已建立订阅。"""
        try:
            if rag and self.tag is None:
                self.tag = await self.rabbitmq.consume(self._handle)
            if search and self.search_tag is None:
                self.search_tag = await self.rabbitmq.consume_search(self._handle_search)
            if kg and self.kg_tag is None:
                self.kg_tag = await self.rabbitmq.consume_kg(self._handle_kg)
        except BaseException:
            await self.stop()
            raise

    async def _handle(self, task: ReindexMessage) -> None:
        """记录在途任务；异常和取消继续传给 RabbitMQ 边界。"""
        current = asyncio.current_task()
        if current is not None:
            self.active.add(current)
        try:
            await self.orchestrator.handle_task(task)
        except Exception:
            self.failed += 1
            raise
        else:
            self.completed += 1
        finally:
            if current is not None:
                self.active.discard(current)

    async def _handle_search(self, task: SearchIndexMessage) -> None:
        """Search 计数独立，异常不吞掉；关闭取消不计作业务失败。"""
        current = asyncio.current_task()
        if current is not None:
            self.active.add(current)
        try:
            await self.orchestrator.handle_search_task(task)
        except Exception:
            self.search_failed += 1
            raise
        else:
            self.search_completed += 1
        finally:
            if current is not None:
                self.active.discard(current)

    async def _handle_kg(self, task: KgBuildMessage) -> None:
        """KG 计数独立；失败传播，取消不计业务失败。"""
        current = asyncio.current_task()
        if current is not None:
            self.active.add(current)
        try:
            await self.orchestrator.handle_kg_task(task)
        except Exception:
            self.kg_failed += 1
            raise
        else:
            self.kg_completed += 1
        finally:
            if current is not None:
                self.active.discard(current)

    async def stop(self) -> None:
        """先停止接收，再取消在途任务；关闭通道后未ACK消息可重投。"""
        tag, self.tag = self.tag, None
        search_tag, self.search_tag = self.search_tag, None
        kg_tag, self.kg_tag = self.kg_tag, None
        try:
            for value, kind in ((tag, "rag"), (search_tag, "search"), (kg_tag, "kg")):
                if value is None:
                    continue
                try:
                    if kind == "kg":
                        await self.rabbitmq.cancel_consumer(value, kg=True)
                    elif kind == "search":
                        await self.rabbitmq.cancel_consumer(value, search=True)
                    else:
                        await self.rabbitmq.cancel_consumer(value)
                except Exception as exc:
                    logger.warning("Index subscription close failed: kind=%s error=%s", kind, type(exc).__name__)
        finally:
            pending = list(self.active)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    def status(self) -> dict:
        """返回进程观察信息；连接是否可用还应通过 MQ 健康 RPC 核对。"""
        return {
            "status": "running" if any((self.tag, self.search_tag, self.kg_tag)) else "stopped",
            "queue": self.rabbitmq.topology.queue,
            "search_queue": self.rabbitmq.topology.search_queue,
            "kg_queue": self.rabbitmq.topology.kg_queue,
            "rag_status": "running" if self.tag is not None else "stopped",
            "search_status": "running" if self.search_tag is not None else "stopped",
            "kg_status": "running" if self.kg_tag is not None else "stopped",
            "active_tasks": len(self.active),
            "completed_tasks": self.completed,
            "failed_tasks": self.failed,
            "search_completed_tasks": self.search_completed,
            "search_failed_tasks": self.search_failed,
            "kg_completed_tasks": self.kg_completed,
            "kg_failed_tasks": self.kg_failed,
        }
