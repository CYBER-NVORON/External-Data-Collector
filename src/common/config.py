from dataclasses import dataclass
from functools import lru_cache
import os


def _get_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    POSTGRES_DSN: str
    RABBIT_URL: str
    KAFKA_BOOTSTRAP_SERVERS: str
    QUEUE_NAME: str
    KAFKA_TOPIC_RESULTS: str
    KAFKA_TOPIC_TASK_EVENTS: str
    KAFKA_CONSUMER_GROUP: str
    SELENIUM_REMOTE_URL: str
    LOG_LEVEL: str
    RABBIT_MAX_RETRIES: int
    WORKER_PAGE_LOAD_WAIT_SECONDS: int
    WORKER_MAX_ITEMS: int


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        POSTGRES_DSN=os.getenv(
            "POSTGRES_DSN", "postgresql+psycopg2://crawler:crawler@postgres:5432/crawler"
        ),
        RABBIT_URL=os.getenv("RABBIT_URL", "amqp://guest:guest@rabbitmq:5672/%2F"),
        KAFKA_BOOTSTRAP_SERVERS=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        QUEUE_NAME=os.getenv("QUEUE_NAME", "crawler.tasks"),
        KAFKA_TOPIC_RESULTS=os.getenv("KAFKA_TOPIC_RESULTS", "crawler.results"),
        KAFKA_TOPIC_TASK_EVENTS=os.getenv("KAFKA_TOPIC_TASK_EVENTS", "crawler.task_events"),
        KAFKA_CONSUMER_GROUP=os.getenv("KAFKA_CONSUMER_GROUP", "crawler.processor"),
        SELENIUM_REMOTE_URL=os.getenv("SELENIUM_REMOTE_URL", "http://selenium:4444/wd/hub"),
        LOG_LEVEL=os.getenv("LOG_LEVEL", "INFO"),
        RABBIT_MAX_RETRIES=_get_int("RABBIT_MAX_RETRIES", 3),
        WORKER_PAGE_LOAD_WAIT_SECONDS=_get_int("WORKER_PAGE_LOAD_WAIT_SECONDS", 2),
        WORKER_MAX_ITEMS=_get_int("WORKER_MAX_ITEMS", 50),
    )
