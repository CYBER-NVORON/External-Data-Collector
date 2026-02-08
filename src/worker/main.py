from __future__ import annotations

from datetime import datetime, timezone
from functools import partial
import json
import logging
import time
from typing import Any

import pika

from common.config import get_settings
from common.enums import ParserType
from common.kafka import build_kafka_producer, serialize_event
from common.logging import setup_logging
from common.rabbit import connect_rabbitmq, declare_task_queue, publish_json_message
from common.schemas import CrawlerResultEvent, TaskEvent, TaskQueueMessage
from worker.scraper import TemporaryScrapeError, scrape_page


settings = get_settings()
setup_logging(service_name="selenium_worker", level=settings.LOG_LEVEL)
logger = logging.getLogger(__name__)


def _publish_task_event(
    producer: Any,
    *,
    event_type: str,
    task_id: int,
    url: str | None = None,
    items_count: int | None = None,
    error_message: str | None = None,
) -> None:
    event = TaskEvent(
        event_type=event_type,
        task_id=task_id,
        fetched_at=datetime.now(tz=timezone.utc),
        url=url,
        items_count=items_count,
        error_message=error_message,
    )
    producer.send(settings.KAFKA_TOPIC_TASK_EVENTS, value=serialize_event(event))


def _publish_results(
    producer: Any,
    *,
    task_id: int,
    source_name: str | None,
    url: str,
    items: list[dict[str, Any]],
) -> None:
    for item in items:
        event = CrawlerResultEvent(
            task_id=task_id,
            source_name=source_name,
            fetched_at=datetime.now(tz=timezone.utc),
            url=url,
            data=item,
        )
        producer.send(settings.KAFKA_TOPIC_RESULTS, value=serialize_event(event))


def _send_to_dlq(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    payload: dict[str, Any],
    attempts: int,
    error_message: str,
) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=f"{settings.QUEUE_NAME}.dlq",
        body=json.dumps(payload, ensure_ascii=True).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,
            headers={"x-attempts": attempts, "x-error-message": error_message},
        ),
    )


def _decode_payload(body: bytes) -> tuple[TaskQueueMessage, dict[str, Any]]:
    parsed_raw = json.loads(body.decode("utf-8"))
    parsed_model = TaskQueueMessage.model_validate(parsed_raw)
    return parsed_model, parsed_raw


def _handle_retry(
    *,
    channel: pika.adapters.blocking_connection.BlockingChannel,
    method: Any,
    properties: pika.BasicProperties | None,
    payload_dict: dict[str, Any],
    task_id: int,
    exc: Exception,
    producer: Any,
) -> None:
    headers = dict((properties.headers if properties is not None else None) or {})
    attempts = int(headers.get("x-attempts", 0))

    if attempts < settings.RABBIT_MAX_RETRIES:
        next_attempt = attempts + 1
        headers["x-attempts"] = next_attempt
        publish_json_message(
            channel=channel,
            queue_name=settings.QUEUE_NAME,
            payload=payload_dict,
            headers=headers,
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        logger.error(
            "Temporary failure. Message republished for retry",
            extra={"task_id": task_id, "attempt": next_attempt, "error": str(exc)},
        )
        return

    _send_to_dlq(channel=channel, payload=payload_dict, attempts=attempts, error_message=str(exc))
    _publish_task_event(
        producer,
        event_type="task_failed",
        task_id=task_id,
        error_message=str(exc),
        url=payload_dict.get("url"),
    )
    producer.flush()
    channel.basic_ack(delivery_tag=method.delivery_tag)
    logger.error(
        "Task moved to DLQ after retries exhausted",
        extra={"task_id": task_id, "attempts": attempts, "error": str(exc)},
    )


def on_message(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    method: Any,
    properties: pika.BasicProperties | None,
    body: bytes,
    *,
    producer: Any,
) -> None:
    payload: TaskQueueMessage | None = None
    payload_dict: dict[str, Any] | None = None

    try:
        payload, payload_dict = _decode_payload(body)
        logger.info("Start task processing", extra={"task_id": payload.task_id, "url": payload.url})

        items = scrape_page(
            parser_type=ParserType(payload.parser_type),
            url=payload.url,
            selectors=payload.selectors,
            selenium_remote_url=settings.SELENIUM_REMOTE_URL,
            wait_seconds=settings.WORKER_PAGE_LOAD_WAIT_SECONDS,
            max_items=settings.WORKER_MAX_ITEMS,
        )
        logger.info("Items extracted", extra={"task_id": payload.task_id, "items_count": len(items)})

        _publish_results(
            producer=producer,
            task_id=payload.task_id,
            source_name=payload.source_name,
            url=payload.url,
            items=items,
        )
        _publish_task_event(
            producer=producer,
            event_type="task_finished",
            task_id=payload.task_id,
            url=payload.url,
            items_count=len(items),
        )
        producer.flush()

        channel.basic_ack(delivery_tag=method.delivery_tag)
        logger.info(
            "Task processed successfully",
            extra={"task_id": payload.task_id, "produced_events": len(items)},
        )
    except TemporaryScrapeError as exc:
        if payload is None or payload_dict is None:
            channel.basic_ack(delivery_tag=method.delivery_tag)
            logger.error("Temporary error but payload is invalid", extra={"error": str(exc)})
            return
        _handle_retry(
            channel=channel,
            method=method,
            properties=properties,
            payload_dict=payload_dict,
            task_id=payload.task_id,
            exc=exc,
            producer=producer,
        )
    except Exception as exc:
        task_id = payload.task_id if payload else None
        if payload_dict is not None and task_id is not None:
            _send_to_dlq(channel=channel, payload=payload_dict, attempts=-1, error_message=str(exc))
            _publish_task_event(
                producer,
                event_type="task_failed",
                task_id=task_id,
                error_message=str(exc),
                url=payload_dict.get("url"),
            )
            producer.flush()
        channel.basic_ack(delivery_tag=method.delivery_tag)
        logger.exception("Permanent task failure", extra={"task_id": task_id})


def run_worker() -> None:
    while True:
        rabbit_connection: pika.BlockingConnection | None = None
        producer = None
        try:
            producer = build_kafka_producer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                client_id="selenium-worker",
            )

            rabbit_connection = connect_rabbitmq(settings.RABBIT_URL)
            channel = rabbit_connection.channel()
            declare_task_queue(channel=channel, queue_name=settings.QUEUE_NAME)
            channel.queue_declare(queue=f"{settings.QUEUE_NAME}.dlq", durable=True)
            channel.basic_qos(prefetch_count=1)

            callback = partial(on_message, producer=producer)
            channel.basic_consume(
                queue=settings.QUEUE_NAME,
                on_message_callback=callback,
                auto_ack=False,
            )

            logger.info("Worker is consuming queue", extra={"queue": settings.QUEUE_NAME})
            channel.start_consuming()
        except Exception:
            logger.exception("Worker loop error. Restarting in 5 seconds")
            time.sleep(5)
        finally:
            if rabbit_connection is not None and rabbit_connection.is_open:
                rabbit_connection.close()
            if producer is not None:
                producer.close()


if __name__ == "__main__":
    run_worker()
