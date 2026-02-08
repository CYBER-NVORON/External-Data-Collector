import json
from typing import Any

from kafka import KafkaConsumer, KafkaProducer


def parse_bootstrap_servers(raw_servers: str) -> list[str]:
    return [server.strip() for server in raw_servers.split(",") if server.strip()]


def build_kafka_producer(bootstrap_servers: str, client_id: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=parse_bootstrap_servers(bootstrap_servers),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=True).encode("utf-8"),
        retries=5,
        acks="all",
        linger_ms=20,
        max_block_ms=10000,
        client_id=client_id,
    )


def build_kafka_consumer(
    bootstrap_servers: str,
    group_id: str,
    topics: list[str],
    client_id: str,
) -> KafkaConsumer:
    return KafkaConsumer(
        *topics,
        bootstrap_servers=parse_bootstrap_servers(bootstrap_servers),
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=1000,
        client_id=client_id,
    )


def kafka_check(bootstrap_servers: str) -> bool:
    producer: KafkaProducer | None = None
    try:
        producer = build_kafka_producer(bootstrap_servers=bootstrap_servers, client_id="api-healthcheck")
        return bool(producer.bootstrap_connected())
    except Exception:
        return False
    finally:
        if producer is not None:
            producer.close()


def serialize_event(model: Any) -> dict[str, Any]:
    if hasattr(model, "model_dump"):
        return model.model_dump(mode="json")
    raise TypeError("Unsupported event type")
