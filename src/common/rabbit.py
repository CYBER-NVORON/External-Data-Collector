import json
from typing import Any

import pika
from pika.adapters.blocking_connection import BlockingChannel


def connect_rabbitmq(url: str) -> pika.BlockingConnection:
    parameters = pika.URLParameters(url)
    parameters.heartbeat = 30
    parameters.blocked_connection_timeout = 30
    return pika.BlockingConnection(parameters=parameters)


def declare_task_queue(channel: BlockingChannel, queue_name: str) -> None:
    channel.queue_declare(queue=queue_name, durable=True)


def publish_json_message(
    channel: BlockingChannel,
    queue_name: str,
    payload: dict[str, Any],
    headers: dict[str, Any] | None = None,
) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue_name,
        body=json.dumps(payload, ensure_ascii=True).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,
            headers=headers or {},
        ),
    )
