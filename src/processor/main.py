from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import logging
import re
import time
from typing import Any

from sqlalchemy import select

from common.config import get_settings
from common.db import session_scope
from common.enums import TaskStatus
from common.kafka import build_kafka_consumer
from common.logging import setup_logging
from common.models import Result, Task


settings = get_settings()
setup_logging(service_name="data_processor", level=settings.LOG_LEVEL)
logger = logging.getLogger(__name__)

PRICE_REGEX = re.compile(r"[^0-9,.\-]")


def _clean_string(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        return str(value)
    cleaned = " ".join(value.replace("\n", " ").split())
    return cleaned or None


def _clean_data(value: Any) -> Any:
    if isinstance(value, dict):
        result: dict[str, Any] = {}
        for key, item in value.items():
            normalized = _clean_data(item)
            if normalized in (None, "", [], {}):
                continue
            result[str(key)] = normalized
        return result
    if isinstance(value, list):
        result_list = [_clean_data(item) for item in value]
        return [item for item in result_list if item not in (None, "", [], {})]
    if isinstance(value, str):
        return _clean_string(value)
    return value


def _parse_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        normalized = value.replace("Z", "+00:00")
        parsed = datetime.fromisoformat(normalized)
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed
    raise ValueError("Invalid datetime value")


def _parse_price(value: Any) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, (int, float, Decimal)):
        return Decimal(str(value))
    if not isinstance(value, str):
        return None

    cleaned = PRICE_REGEX.sub("", value).strip()
    if not cleaned:
        return None
    if cleaned.count(",") == 1 and cleaned.count(".") == 0:
        cleaned = cleaned.replace(",", ".")
    elif cleaned.count(",") > 0 and cleaned.count(".") > 0:
        cleaned = cleaned.replace(",", "")

    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return None


def _set_task_status(task: Task, status: TaskStatus, error_message: str | None = None) -> None:
    task.status = status.value
    task.error_message = error_message
    task.updated_at = datetime.now(tz=timezone.utc)


def process_result_event(payload: dict[str, Any]) -> None:
    task_id = int(payload["task_id"])
    with session_scope() as db:
        task = db.get(Task, task_id)
        if task is None:
            logger.error("Result event for unknown task", extra={"task_id": task_id})
            return

        raw_data = payload.get("data")
        if not isinstance(raw_data, dict):
            raise ValueError("Result payload.data must be an object")

        cleaned_data = _clean_data(raw_data)
        if not isinstance(cleaned_data, dict):
            cleaned_data = {}

        title = _clean_string(cleaned_data.get("title"))
        link = _clean_string(cleaned_data.get("link"))
        price = _parse_price(cleaned_data.get("price"))

        if link:
            duplicate_stmt = select(Result.id).where(Result.task_id == task_id, Result.link == link)
            duplicate = db.execute(duplicate_stmt).scalar_one_or_none()
            if duplicate is not None:
                logger.info("Duplicate result skipped", extra={"task_id": task_id, "link": link})
                if task.status in {TaskStatus.PENDING.value, TaskStatus.QUEUED.value}:
                    _set_task_status(task, TaskStatus.PROCESSING)
                return

        result = Result(
            task_id=task_id,
            fetched_at=_parse_datetime(payload["fetched_at"]),
            url=_clean_string(payload.get("url")) or task.url,
            title=title,
            price=price,
            link=link,
            data=cleaned_data,
        )
        db.add(result)

        if task.status in {TaskStatus.PENDING.value, TaskStatus.QUEUED.value}:
            _set_task_status(task, TaskStatus.PROCESSING)

        logger.info("Result persisted", extra={"task_id": task_id, "link": link})


def process_task_event(payload: dict[str, Any]) -> None:
    task_id = int(payload["task_id"])
    event_type = str(payload.get("event_type", "")).strip()

    with session_scope() as db:
        task = db.get(Task, task_id)
        if task is None:
            logger.error("Task event for unknown task", extra={"task_id": task_id, "event_type": event_type})
            return

        if event_type == "task_finished":
            if task.status != TaskStatus.FAILED.value:
                _set_task_status(task, TaskStatus.DONE)
        elif event_type == "task_failed":
            _set_task_status(
                task,
                TaskStatus.FAILED,
                error_message=_clean_string(payload.get("error_message")) or "Task failed in worker",
            )
        else:
            logger.info("Ignoring unknown task event type", extra={"task_id": task_id, "event_type": event_type})
            return

        logger.info("Task status updated from event", extra={"task_id": task_id, "event_type": event_type})


def run_processor() -> None:
    while True:
        consumer = None
        try:
            consumer = build_kafka_consumer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                group_id=settings.KAFKA_CONSUMER_GROUP,
                topics=[settings.KAFKA_TOPIC_RESULTS, settings.KAFKA_TOPIC_TASK_EVENTS],
                client_id="crawler-data-processor",
            )
            logger.info(
                "Kafka consumer started",
                extra={
                    "topics": [settings.KAFKA_TOPIC_RESULTS, settings.KAFKA_TOPIC_TASK_EVENTS],
                    "group_id": settings.KAFKA_CONSUMER_GROUP,
                },
            )

            while True:
                records = consumer.poll(timeout_ms=1000, max_records=50)
                if not records:
                    continue

                for topic_partition, messages in records.items():
                    for message in messages:
                        try:
                            if topic_partition.topic == settings.KAFKA_TOPIC_RESULTS:
                                process_result_event(message.value)
                            elif topic_partition.topic == settings.KAFKA_TOPIC_TASK_EVENTS:
                                process_task_event(message.value)
                            consumer.commit()
                        except Exception:
                            logger.exception(
                                "Failed to process kafka message",
                                extra={"topic": topic_partition.topic, "offset": message.offset},
                            )
                            consumer.commit()
        except Exception:
            logger.exception("Processor loop error. Restarting in 5 seconds")
            time.sleep(5)
        finally:
            if consumer is not None:
                consumer.close()


if __name__ == "__main__":
    run_processor()
