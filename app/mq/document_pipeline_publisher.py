"""发布/删除之后独立投递 RAG、Search、KG；不提供三消息原子提交。"""

import asyncio
import logging
from dataclasses import dataclass
from uuid import UUID

from app.mq.messages import KgBuildMessage, ReindexMessage, SearchIndexMessage
from app.mq.rabbitmq import RabbitMQ, RabbitMQError
from app.pipeline.search_document import SearchDocument


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeliveryResult:
    """一次 broker 投递确认；queued 不表示索引已经完成。"""

    task_id: UUID
    status: str
    error: str | None = None


class DocumentPipelinePublisher:
    """PG 提交后使用现有 MQ 客户端，某一路失败仍尝试另一路。"""

    def __init__(self, rabbitmq: RabbitMQ) -> None:
        self.rabbitmq = rabbitmq

    async def _send(self, task: ReindexMessage | SearchIndexMessage | KgBuildMessage) -> DeliveryResult:
        """脱敏失败并返回未确认结果；取消继续传播，不自动重发。"""
        try:
            await self.rabbitmq.publish(task)
        except RabbitMQError as exc:
            logger.warning("Index delivery unconfirmed: task_id=%s type=%s error=%s",
                           task.task_id, task.type, type(exc).__name__)
            return DeliveryResult(task.task_id, "unconfirmed", str(exc))
        return DeliveryResult(task.task_id, "queued")

    async def after_publish(self, rag: ReindexMessage, document: SearchDocument) -> tuple[DeliveryResult, DeliveryResult, DeliveryResult]:
        """三路只投递ID；document参数保留调用兼容，不把正文放入新消息。"""
        search = SearchIndexMessage(type="INDEX", document_id=document.id)
        kg = KgBuildMessage(type="BUILD_BY_DOC_IDS", document_ids=[document.id])
        return tuple(await asyncio.gather(self._send(rag), self._send(search), self._send(kg)))

    async def after_unpublish(self, document_id: str) -> tuple[DeliveryResult, DeliveryResult, DeliveryResult]:
        """软删除后分别通知三套加工数据；每路都有独立确认结果。"""
        rag = ReindexMessage(type="DELETE_BY_DOC_IDS", document_ids=[document_id])
        search = SearchIndexMessage(type="DELETE", document_id=document_id)
        kg = KgBuildMessage(type="DELETE_BY_DOC_IDS", document_ids=[document_id])
        return tuple(await asyncio.gather(self._send(rag), self._send(search), self._send(kg)))
