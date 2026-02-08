from enum import StrEnum


class ParserType(StrEnum):
    STATIC = "static"
    DYNAMIC = "dynamic"


class TaskStatus(StrEnum):
    PENDING = "pending"
    QUEUED = "queued"
    PROCESSING = "processing"
    DONE = "done"
    FAILED = "failed"
