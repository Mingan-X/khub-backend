from fastapi import Request

from app.mq.rabbitmq import RabbitMQ


async def get_rabbitmq(request: Request) -> RabbitMQ:
    """取得应用 lifespan 创建的共享客户端，不连接或投递消息。"""
    return request.app.state.rabbitmq
