from datetime import datetime, timezone
import logging

from fastapi import Depends, FastAPI, HTTPException, Query, status
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from common.config import get_settings
from common.db import SessionLocal, get_db_session
from common.enums import ParserType, TaskStatus
from common.kafka import kafka_check
from common.logging import setup_logging
from common.models import Result, Task
from common.rabbit import connect_rabbitmq, declare_task_queue, publish_json_message
from common.schemas import (
    ResultItemResponse,
    TaskCreateRequest,
    TaskCreateResponse,
    TaskEnqueueResponse,
    TaskQueueMessage,
    TaskResponse,
    TaskResultsResponse,
)


settings = get_settings()
setup_logging(service_name="api", level=settings.LOG_LEVEL)
logger = logging.getLogger(__name__)

app = FastAPI(title="External Data Collector API", version="1.0.0")


def task_to_response(task: Task) -> TaskResponse:
    return TaskResponse(
        task_id=task.id,
        url=task.url,
        parser_type=ParserType(task.parser_type),
        source_name=task.source_name,
        status=TaskStatus(task.status),
        selectors=task.selectors,
        meta=task.meta,
        error_message=task.error_message,
        created_at=task.created_at,
        updated_at=task.updated_at,
    )


@app.post(
    "/tasks",
    response_model=TaskCreateResponse,
    status_code=status.HTTP_201_CREATED,
    include_in_schema=False,
)
@app.post(
    "/api/v1/tasks",
    response_model=TaskCreateResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_task(payload: TaskCreateRequest, db: Session = Depends(get_db_session)) -> TaskCreateResponse:
    task = Task(
        url=payload.url,
        parser_type=payload.parser_type.value,
        source_name=payload.source_name,
        status=TaskStatus.PENDING.value,
        selectors=payload.selectors,
        meta=payload.meta,
    )
    db.add(task)
    db.commit()
    db.refresh(task)

    logger.info("Task created", extra={"task_id": task.id})
    return TaskCreateResponse(
        task_id=task.id,
        status=TaskStatus(task.status),
        created_at=task.created_at,
    )


@app.get("/tasks/{task_id}", response_model=TaskResponse, include_in_schema=False)
@app.get("/api/v1/tasks/{task_id}", response_model=TaskResponse)
def get_task(task_id: int, db: Session = Depends(get_db_session)) -> TaskResponse:
    task = db.get(Task, task_id)
    if task is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")
    return task_to_response(task)


@app.get("/tasks", response_model=list[TaskResponse], include_in_schema=False)
@app.get("/api/v1/tasks", response_model=list[TaskResponse])
def list_tasks(
    status_filter: TaskStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db_session),
) -> list[TaskResponse]:
    stmt = select(Task)

    if status_filter is not None:
        stmt = stmt.where(Task.status == status_filter.value)

    stmt = stmt.order_by(Task.created_at.desc()).limit(limit).offset(offset)

    tasks = db.execute(stmt).scalars().all()
    return [task_to_response(task) for task in tasks]


@app.post("/tasks/{task_id}/enqueue", response_model=TaskEnqueueResponse, include_in_schema=False)
@app.post("/api/v1/tasks/{task_id}/enqueue", response_model=TaskEnqueueResponse)
def enqueue_task(task_id: int, db: Session = Depends(get_db_session)) -> TaskEnqueueResponse:
    task = db.get(Task, task_id)
    if task is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")

    allowed_statuses = {TaskStatus.PENDING.value, TaskStatus.FAILED.value}
    if task.status not in allowed_statuses:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Task in status '{task.status}' cannot be enqueued",
        )

    queue_message = TaskQueueMessage(
        task_id=task.id,
        url=task.url,
        parser_type=ParserType(task.parser_type),
        source_name=task.source_name,
        selectors=task.selectors,
        meta=task.meta,
    ).model_dump(mode="json")

    connection = None
    try:
        connection = connect_rabbitmq(settings.RABBIT_URL)
        channel = connection.channel()
        declare_task_queue(channel, settings.QUEUE_NAME)
        publish_json_message(
            channel=channel,
            queue_name=settings.QUEUE_NAME,
            payload=queue_message,
            headers={"x-attempts": 0},
        )
    except Exception as exc:
        logger.exception("Failed to publish task to RabbitMQ", extra={"task_id": task.id})
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"RabbitMQ publish failed: {exc}",
        ) from exc
    finally:
        if connection is not None and connection.is_open:
            connection.close()

    task.status = TaskStatus.QUEUED.value
    task.error_message = None
    task.updated_at = datetime.now(tz=timezone.utc)
    db.commit()

    logger.info("Task enqueued", extra={"task_id": task.id})
    return TaskEnqueueResponse(task_id=task.id, status=TaskStatus(task.status))


@app.get(
    "/tasks/{task_id}/results",
    response_model=TaskResultsResponse,
    include_in_schema=False,
)
@app.get("/api/v1/tasks/{task_id}/results", response_model=TaskResultsResponse)
def get_task_results(
    task_id: int,
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db_session),
) -> TaskResultsResponse:
    task = db.get(Task, task_id)
    if task is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")

    stmt = (
        select(Result)
        .where(Result.task_id == task_id)
        .order_by(Result.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    count_stmt = select(func.count()).select_from(Result).where(Result.task_id == task_id)

    results = db.execute(stmt).scalars().all()
    total = db.execute(count_stmt).scalar_one()

    return TaskResultsResponse(
        task_id=task_id,
        items=[ResultItemResponse.model_validate(item) for item in results],
        count=total,
    )


@app.get("/health")
def healthcheck() -> dict:
    checks: dict[str, str] = {}
    overall_ok = True

    db_session = SessionLocal()
    try:
        db_session.execute(text("SELECT 1"))
        checks["postgres"] = "ok"
    except Exception as exc:
        checks["postgres"] = f"error: {exc}"
        overall_ok = False
    finally:
        db_session.close()

    rabbit_connection = None
    try:
        rabbit_connection = connect_rabbitmq(settings.RABBIT_URL)
        checks["rabbitmq"] = "ok"
    except Exception as exc:
        checks["rabbitmq"] = f"error: {exc}"
        overall_ok = False
    finally:
        if rabbit_connection is not None and rabbit_connection.is_open:
            rabbit_connection.close()

    kafka_ok = kafka_check(settings.KAFKA_BOOTSTRAP_SERVERS)
    checks["kafka"] = "ok" if kafka_ok else "error"
    if not kafka_ok:
        overall_ok = False

    return {"status": "ok" if overall_ok else "degraded", "checks": checks}
