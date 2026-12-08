import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import aio_pika
from aio_pika.abc import AbstractIncomingMessage

from app.core.config import Settings
from app.mq.messages import KgBuildMessage, ReindexMessage, SearchIndexMessage


logger = logging.getLogger(__name__)
MessageHandler = Callable[[ReindexMessage], Awaitable[None]]
SearchMessageHandler = Callable[[SearchIndexMessage], Awaitable[None]]
KgMessageHandler = Callable[[KgBuildMessage], Awaitable[None]]
MAX_MESSAGE_BYTES = 16 * 1024


@dataclass(frozen=True)
class RabbitTopology:
    """主队列与失败队列的路由名称；验收可使用独立名称。"""

    exchange: str = "rag.reindex.exchange"
    queue: str = "kh.rag.reindex.queue"
    routing_key: str = "rag.reindex.by_ids"
    dead_exchange: str = "rag.reindex.dead.exchange"
    dead_queue: str = "kh.rag.reindex.dead.queue"
    dead_routing_key: str = "rag.reindex.failed"
    delete_routing_key: str = "rag.reindex.delete"
    search_exchange: str = "search.index.exchange"
    search_queue: str = "kh.search.index.queue"
    search_routing_key: str = "search.index.document"
    search_delete_routing_key: str = "search.index.delete"
    search_dead_exchange: str = "search.index.dead.exchange"
    search_dead_queue: str = "kh.search.index.dead.queue"
    search_dead_routing_key: str = "search.index.failed"
    kg_exchange: str = "kg.graph.exchange"
    kg_queue: str = "kh.kg.graph.queue"
    kg_routing_key: str = "kg.graph.build.by_ids"
    kg_delete_routing_key: str = "kg.graph.delete"
    kg_dead_exchange: str = "kg.graph.dead.exchange"
    kg_dead_queue: str = "kh.kg.graph.dead.queue"
    kg_dead_routing_key: str = "kg.graph.failed"


class RabbitMQError(RuntimeError):
    """连接、投递或检查失败；消息不含连接 URL 和凭据。"""


class RabbitMQ:
    """管理异步 AMQP 连接与通信，不执行分块或 Embedding。

    每个应用进程创建一个实例；调用方负责 start()/close()。
    消费者必须在真实处理完成后返回，异常应传到消息处理边界。
    """

    def __init__(
        self, config: Settings, topology: RabbitTopology | None = None,
    ) -> None:
        self.config = config
        self.topology = topology or RabbitTopology()
        self.connection = None
        self.channel = None
        self.exchange = None
        self.queue = None
        self.search_exchange = None
        self.search_queue = None
        self.kg_exchange = None
        self.kg_queue = None

    async def start(self) -> None:
        """连接并声明持久拓扑；部分初始化失败也释放连接。"""
        if not self.config.rabbitmq_enabled:
            return
        try:
            async with asyncio.timeout(self.config.rabbitmq_timeout_seconds):
                await self._open()
        except asyncio.CancelledError:
            await self.close()
            raise
        except Exception as exc:
            await self.close()
            raise RabbitMQError(f"RabbitMQ 初始化失败：{type(exc).__name__}") from None

    async def _open(self) -> None:
        """建立连接、确认通道和路由，受 start() 的总等待预算约束。"""
        def own_connection(*args, **kwargs):
            # 在等待连接成功前取得对象，失败/取消时也能关闭重连任务。
            self.connection = aio_pika.RobustConnection(*args, **kwargs)
            return self.connection

        self.connection = await aio_pika.connect_robust(
            self.config.rabbitmq_url.get_secret_value(),
            timeout=self.config.rabbitmq_timeout_seconds,
            connection_class=own_connection,
        )
        self.channel = await self.connection.channel(
            publisher_confirms=True, on_return_raises=True,
        )
        await self.channel.set_qos(prefetch_count=self.config.rabbitmq_prefetch)
        self.exchange = await self.channel.declare_exchange(
            self.topology.exchange, aio_pika.ExchangeType.TOPIC, durable=True,
        )
        dead_exchange = await self.channel.declare_exchange(
            self.topology.dead_exchange, aio_pika.ExchangeType.DIRECT, durable=True,
        )
        dead_queue = await self.channel.declare_queue(self.topology.dead_queue, durable=True)
        await dead_queue.bind(dead_exchange, routing_key=self.topology.dead_routing_key)
        self.queue = await self.channel.declare_queue(
            self.topology.queue, durable=True,
            arguments={
                "x-dead-letter-exchange": self.topology.dead_exchange,
                "x-dead-letter-routing-key": self.topology.dead_routing_key,
            },
        )
        await self.queue.bind(self.exchange, routing_key=self.topology.routing_key)
        await self.queue.bind(self.exchange, routing_key=self.topology.delete_routing_key)
        self.search_exchange = await self.channel.declare_exchange(
            self.topology.search_exchange, aio_pika.ExchangeType.TOPIC, durable=True,
        )
        search_dead = await self.channel.declare_exchange(
            self.topology.search_dead_exchange, aio_pika.ExchangeType.DIRECT, durable=True,
        )
        search_dead_queue = await self.channel.declare_queue(self.topology.search_dead_queue, durable=True)
        await search_dead_queue.bind(search_dead, routing_key=self.topology.search_dead_routing_key)
        self.search_queue = await self.channel.declare_queue(
            self.topology.search_queue, durable=True,
            arguments={"x-dead-letter-exchange": self.topology.search_dead_exchange,
                       "x-dead-letter-routing-key": self.topology.search_dead_routing_key},
        )
        await self.search_queue.bind(self.search_exchange, routing_key=self.topology.search_routing_key)
        await self.search_queue.bind(self.search_exchange, routing_key=self.topology.search_delete_routing_key)

        self.kg_exchange = await self.channel.declare_exchange(
            self.topology.kg_exchange, aio_pika.ExchangeType.TOPIC, durable=True)
        kg_dead = await self.channel.declare_exchange(
            self.topology.kg_dead_exchange, aio_pika.ExchangeType.DIRECT, durable=True)
        kg_dead_queue = await self.channel.declare_queue(self.topology.kg_dead_queue, durable=True)
        await kg_dead_queue.bind(kg_dead, routing_key=self.topology.kg_dead_routing_key)
        self.kg_queue = await self.channel.declare_queue(self.topology.kg_queue, durable=True,
            arguments={"x-dead-letter-exchange": self.topology.kg_dead_exchange,
                       "x-dead-letter-routing-key": self.topology.kg_dead_routing_key})
        await self.kg_queue.bind(self.kg_exchange, routing_key=self.topology.kg_routing_key)
        await self.kg_queue.bind(self.kg_exchange, routing_key=self.topology.kg_delete_routing_key)

    async def publish(self, task: ReindexMessage | SearchIndexMessage | KgBuildMessage) -> None:
        """投递持久消息并等待 broker 确认；失败抛异常，不静默返回。"""
        if isinstance(task, SearchIndexMessage):
            exchange = self.search_exchange
            routing_key = (self.topology.search_routing_key if task.type == "INDEX"
                           else self.topology.search_delete_routing_key)
        elif isinstance(task, KgBuildMessage):
            exchange = self.kg_exchange
            routing_key = (self.topology.kg_delete_routing_key if task.type == "DELETE_BY_DOC_IDS"
                           else self.topology.kg_routing_key)
        elif isinstance(task, ReindexMessage):
            exchange = self.exchange
            routing_key = (self.topology.routing_key if task.type == "BY_DOC_IDS"
                           else self.topology.delete_routing_key)
        else:
            raise RabbitMQError("不支持的索引消息类型")
        if exchange is None:
            raise RabbitMQError("RabbitMQ 尚未连接或已禁用")
        # 只省略新消息顶层空快照；旧快照内部的必填可空字段必须保留。
        omit = {"document"} if isinstance(task, SearchIndexMessage) and task.document is None else None
        body = task.model_dump_json(by_alias=True, exclude=omit).encode("utf-8")
        if len(body) > MAX_MESSAGE_BYTES:
            raise RabbitMQError("索引消息超过 16 KiB，未投递")
        message = aio_pika.Message(
            body=body,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(task.task_id),
        )
        try:
            async with asyncio.timeout(self.config.rabbitmq_timeout_seconds):
                await exchange.publish(
                    message, routing_key=routing_key, mandatory=True,
                    timeout=self.config.rabbitmq_timeout_seconds,
                )
        except Exception as exc:
            raise RabbitMQError(f"RabbitMQ 投递失败：{type(exc).__name__}") from None

    async def consume(self, handler: MessageHandler) -> str:
        """注册手动确认的消费者，返回用于取消订阅的 consumer tag。"""
        if self.queue is None:
            raise RabbitMQError("RabbitMQ 尚未连接或已禁用")

        async def callback(message: AbstractIncomingMessage) -> None:
            await self._handle_message(message, handler)

        return await self.queue.consume(callback, no_ack=False)

    async def consume_search(self, handler: SearchMessageHandler) -> str:
        """Search 独立队列，使用相同的手动 ACK/拒绝/取消边界。"""
        if self.search_queue is None:
            raise RabbitMQError("RabbitMQ 尚未连接或已禁用")

        async def callback(message: AbstractIncomingMessage) -> None:
            await self._handle_message(message, handler, model=SearchIndexMessage)

        return await self.search_queue.consume(callback, no_ack=False)

    async def consume_kg(self, handler: KgMessageHandler) -> str:
        """独立 KG 队列，复用同一失败不 ACK/关闭取消边界。"""
        if self.kg_queue is None:
            raise RabbitMQError("RabbitMQ 尚未连接或已禁用")
        async def callback(message: AbstractIncomingMessage) -> None:
            await self._handle_message(message, handler, model=KgBuildMessage)
        return await self.kg_queue.consume(callback, no_ack=False)

    async def cancel_consumer(self, tag: str, *, search: bool = False, kg: bool = False) -> None:
        """停止指定订阅；不删除队列或确认其未完成消息。"""
        queue = self.kg_queue if kg else self.search_queue if search else self.queue
        if queue is None:
            return
        try:
            await queue.cancel(tag, timeout=self.config.rabbitmq_timeout_seconds)
        except Exception as exc:
            raise RabbitMQError(f"RabbitMQ 取消订阅失败：{type(exc).__name__}") from None

    async def _handle_message(
        self, message: AbstractIncomingMessage, handler: MessageHandler | SearchMessageHandler | KgMessageHandler,
        *, model: type[ReindexMessage] | type[SearchIndexMessage] | type[KgBuildMessage] = ReindexMessage,
    ) -> None:
        """成功才 ACK；业务失败/坏消息拒绝进死信；取消时保留未确认。"""
        task = None
        try:
            if len(message.body) > MAX_MESSAGE_BYTES:
                raise ValueError("消息超过 16 KiB")
            task = model.model_validate_json(message.body)
            await handler(task)
        except asyncio.CancelledError:
            # 关闭通道后，未确认消息可由 broker 重新投递。
            raise
        except Exception as exc:
            logger.error(
                "RabbitMQ handler failed: task_id=%s error=%s",
                str(task.task_id) if task is not None else "invalid-message",
                type(exc).__name__,
            )
            await message.reject(requeue=False)
        else:
            await message.ack()

    async def check(self, *, include_search: bool = False, include_kg: bool = False) -> dict[str, str]:
        """实际请求 broker 被动检查主队列，验证当前通信可用。"""
        if not self.config.rabbitmq_enabled:
            return {"status": "disabled"}
        if self.channel is None:
            raise RabbitMQError("RabbitMQ 尚未连接")
        try:
            async with asyncio.timeout(self.config.rabbitmq_timeout_seconds):
                # RobustChannel 的 passive 声明可能只返回缓存对象。
                channel = await self.channel.get_underlay_channel()
                await channel.queue_declare(
                    queue=self.topology.queue, passive=True,
                    timeout=self.config.rabbitmq_timeout_seconds,
                )
                if include_search:
                    await channel.queue_declare(
                        queue=self.topology.search_queue, passive=True,
                        timeout=self.config.rabbitmq_timeout_seconds,
                    )
                if include_kg:
                    await channel.queue_declare(queue=self.topology.kg_queue, passive=True,
                                                timeout=self.config.rabbitmq_timeout_seconds)
        except Exception as exc:
            raise RabbitMQError(f"RabbitMQ 检查失败：{type(exc).__name__}") from None
        result = {"status": "ok", "queue": self.topology.queue}
        if include_search:
            result["search_queue"] = self.topology.search_queue
        if include_kg:
            result["kg_queue"] = self.topology.kg_queue
        return result

    async def close(self) -> None:
        """先关闭通道，再关闭连接；重复关闭安全。"""
        try:
            if self.channel is not None:
                await self.channel.close()
        finally:
            try:
                if self.connection is not None:
                    await self.connection.close()
            finally:
                self.connection = self.channel = self.exchange = self.queue = None
                self.search_exchange = self.search_queue = None
                self.kg_exchange = self.kg_queue = None
