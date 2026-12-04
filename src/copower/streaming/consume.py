"""Contract-validating Kafka consumer with idempotent silver writes and a dead-letter topic."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

from copower.lakehouse import upsert_silver_events
from copower.settings import settings


def consume_events(max_messages: int | None = None) -> int:
    """Consume contract-validated messages and commit offsets after Delta writes."""
    try:
        from confluent_kafka import Consumer, Producer
    except ImportError as exc:
        raise RuntimeError("install the streaming extra with `uv sync --extra streaming`") from exc
    from copower.streaming.schema import validate_event

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "copower-silver-v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dead_letter = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    consumer.subscribe(["xm.market.hourly"])
    handled = 0
    pending: list[dict[str, Any]] = []
    watermark: datetime | None = None
    try:
        while max_messages is None or handled < max_messages:
            message = consumer.poll(1.0)
            if message is None:
                if pending:
                    upsert_silver_events(pending)
                    consumer.commit(asynchronous=False)
                    pending.clear()
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            raw = message.value() or b""
            key = message.key() or b""
            try:
                # Confluent JSON Schema wire format is a 5-byte magic/schema-id prefix,
                # followed by UTF-8 JSON. The producer's contract is registered by subject.
                payload = raw[5:] if len(raw) >= 5 and raw[0] == 0 else raw
                event: Any = json.loads(payload.decode("utf-8"))
                validate_event(event)
                event_time = datetime.fromisoformat(event["timestamp"])
                event["late_event"] = watermark is not None and event_time < watermark - timedelta(
                    hours=24
                )
                watermark = max(event_time, watermark) if watermark else event_time
                # Late events remain eligible for the natural-key Delta merge.
                pending.append(event)
                if len(pending) >= 100:
                    upsert_silver_events(pending)
                    consumer.commit(asynchronous=False)
                    pending.clear()
            except Exception as exc:
                if pending:
                    upsert_silver_events(pending)
                    pending.clear()
                dead_letter.produce(
                    "xm.market.hourly.dlq",
                    key=key,
                    value=json.dumps(
                        {"reason": str(exc), "payload": raw.decode("utf-8", errors="replace")}
                    ).encode(),
                )
                dead_letter.flush(10)
                consumer.commit(message=message, asynchronous=False)
            handled += 1
        if pending:
            upsert_silver_events(pending)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()
    return handled
