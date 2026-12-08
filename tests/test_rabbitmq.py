import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import aio_pika
from pydantic import ValidationError

from app.core.config import Settings
from app.mq.messages import ReindexMessage
from app.mq.rabbitmq import RabbitMQ, RabbitMQError


DOCUMENT_ID = "380594132076204032"


def make_client(**changes):
    config = Settings(_env_file=None, mongo_uri="mongodb://localhost", **changes)
    return RabbitMQ(config)


def incoming(body=None):
    if body is None:
        body = ReindexMessage(document_ids=[DOCUMENT_ID]).model_dump_json(by_alias=True).encode()
    return SimpleNamespace(body=body, ack=AsyncMock(), reject=AsyncMock())


class MessageTests(unittest.TestCase):
    def test_contract_roundtrip_preserves_string_ids(self):
        task = ReindexMessage(document_ids=[DOCUMENT_ID])
        body = task.model_dump_json(by_alias=True)
        self.assertEqual(json.loads(body)["documentIds"], [DOCUMENT_ID])
        self.assertEqual(ReindexMessage.model_validate_json(body), task)

    def test_invalid_ids_types_and_extra_fields_are_rejected(self):
        bad = [[], [DOCUMENT_ID, DOCUMENT_ID], ["0"], ["01"], ["-1"],
               ["１"], [str(2**63)], [int(DOCUMENT_ID)], ["1"] * 101]
        for ids in bad:
            with self.subTest(ids=ids), self.assertRaises(ValidationError):
                ReindexMessage(document_ids=ids)
        for fields in ({"type": "UNKNOWN"}, {"content": "unexpected"}):
            with self.assertRaises(ValidationError):
                ReindexMessage(document_ids=[DOCUMENT_ID], **fields)


class RabbitMQTests(unittest.IsolatedAsyncioTestCase):
    async def test_ack_happens_only_after_handler_finishes(self):
        message = incoming()

        async def handler(task):
            self.assertEqual(task.document_ids, [DOCUMENT_ID])
            message.ack.assert_not_awaited()

        await make_client()._handle_message(message, handler)
        message.ack.assert_awaited_once()
        message.reject.assert_not_awaited()

    async def test_handler_failure_rejects_without_success_ack(self):
        message = incoming()
        with self.assertLogs("app.mq.rabbitmq", level="ERROR"):
            await make_client()._handle_message(message, AsyncMock(side_effect=RuntimeError()))
        message.ack.assert_not_awaited()
        message.reject.assert_awaited_once_with(requeue=False)

    async def test_bad_or_oversized_message_never_calls_handler(self):
        for body in (b"not-json", b"x" * (16 * 1024 + 1)):
            message, handler = incoming(body), AsyncMock()
            with self.assertLogs("app.mq.rabbitmq", level="ERROR"):
                await make_client()._handle_message(message, handler)
            handler.assert_not_awaited()
            message.ack.assert_not_awaited()
            message.reject.assert_awaited_once_with(requeue=False)

    async def test_cancelled_handler_leaves_message_unacknowledged(self):
        message = incoming()
        with self.assertRaises(asyncio.CancelledError):
            await make_client()._handle_message(message, AsyncMock(side_effect=asyncio.CancelledError()))
        message.ack.assert_not_awaited()
        message.reject.assert_not_awaited()

    async def test_publish_uses_confirm_route_and_persistent_message(self):
        client = make_client()
        client.exchange = SimpleNamespace(publish=AsyncMock())
        task = ReindexMessage(document_ids=[DOCUMENT_ID])
        await client.publish(task)
        args, kwargs = client.exchange.publish.await_args
        self.assertEqual(ReindexMessage.model_validate_json(args[0].body), task)
        self.assertEqual(args[0].delivery_mode, aio_pika.DeliveryMode.PERSISTENT)
        self.assertEqual(args[0].message_id, str(task.task_id))
        self.assertTrue(kwargs["mandatory"])
        self.assertEqual(kwargs["routing_key"], client.topology.routing_key)
        client.exchange.publish.side_effect = RuntimeError("amqp://private-credential")
        with self.assertRaises(RabbitMQError) as caught:
            await client.publish(task)
        self.assertNotIn("private-credential", str(caught.exception))

    async def test_unavailable_publish_fails_explicitly(self):
        with self.assertRaises(RabbitMQError):
            await make_client().publish(ReindexMessage(document_ids=[DOCUMENT_ID]))

    async def test_partial_start_failure_closes_channel_and_connection(self):
        channel = SimpleNamespace(set_qos=AsyncMock(), close=AsyncMock(),
                                  declare_exchange=AsyncMock(side_effect=RuntimeError()))
        connection = SimpleNamespace(channel=AsyncMock(return_value=channel), close=AsyncMock())
        client = make_client()
        with patch("app.mq.rabbitmq.aio_pika.connect_robust", new=AsyncMock(return_value=connection)):
            with self.assertRaises(RabbitMQError):
                await client.start()
        connection.channel.assert_awaited_once_with(publisher_confirms=True, on_return_raises=True)
        channel.close.assert_awaited_once()
        connection.close.assert_awaited_once()
        await client.close()
        connection.close.assert_awaited_once()

    async def test_total_start_timeout_covers_topology_setup(self):
        client = make_client(rabbitmq_timeout_seconds=0.01)

        async def slow_open():
            await asyncio.sleep(1)

        with patch.object(client, "_open", new=slow_open):
            with self.assertRaises(RabbitMQError) as caught:
                await client.start()
        self.assertIn("TimeoutError", str(caught.exception))

    async def test_failed_connect_still_closes_created_connection(self):
        client = make_client()
        connection = SimpleNamespace(close=AsyncMock())

        async def fail_connect(url, *, timeout, connection_class):
            connection_class(url)
            raise TimeoutError()

        with patch("app.mq.rabbitmq.aio_pika.RobustConnection", return_value=connection):
            with patch("app.mq.rabbitmq.aio_pika.connect_robust", new=fail_connect):
                with self.assertRaises(RabbitMQError):
                    await client.start()
        connection.close.assert_awaited_once()
        self.assertIsNone(client.connection)

    async def test_health_uses_broker_rpc_instead_of_cached_queue(self):
        client = make_client()
        broker = SimpleNamespace(queue_declare=AsyncMock())
        client.channel = SimpleNamespace(get_underlay_channel=AsyncMock(return_value=broker),
                                         declare_queue=AsyncMock())
        self.assertEqual((await client.check())["status"], "ok")
        broker.queue_declare.assert_awaited_once_with(
            queue=client.topology.queue, passive=True, timeout=client.config.rabbitmq_timeout_seconds,
        )
        client.channel.declare_queue.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
