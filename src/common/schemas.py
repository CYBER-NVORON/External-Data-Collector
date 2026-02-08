from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from common.enums import ParserType, TaskStatus


class TaskCreateRequest(BaseModel):
    url: str = Field(..., min_length=1)
    parser_type: ParserType
    source_name: str | None = None
    selectors: dict[str, Any] | None = None
    meta: dict[str, Any] | None = None


class TaskCreateResponse(BaseModel):
    task_id: int
    status: TaskStatus
    created_at: datetime


class TaskResponse(BaseModel):
    task_id: int
    url: str
    parser_type: ParserType
    source_name: str | None
    status: TaskStatus
    selectors: dict[str, Any] | None = None
    meta: dict[str, Any] | None = None
    error_message: str | None = None
    created_at: datetime
    updated_at: datetime


class TaskEnqueueResponse(BaseModel):
    task_id: int
    status: TaskStatus


class ResultItemResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    task_id: int
    fetched_at: datetime
    url: str
    title: str | None = None
    price: Decimal | None = None
    link: str | None = None
    data: dict[str, Any]
    created_at: datetime


class TaskResultsResponse(BaseModel):
    task_id: int
    items: list[ResultItemResponse]
    count: int


class TaskQueueMessage(BaseModel):
    task_id: int
    url: str
    parser_type: ParserType
    source_name: str | None = None
    selectors: dict[str, Any] | None = None
    meta: dict[str, Any] | None = None


class CrawlerResultEvent(BaseModel):
    task_id: int
    source_name: str | None = None
    fetched_at: datetime
    url: str
    data: dict[str, Any]


class TaskEvent(BaseModel):
    event_type: str
    task_id: int
    fetched_at: datetime
    url: str | None = None
    items_count: int | None = None
    error_message: str | None = None
