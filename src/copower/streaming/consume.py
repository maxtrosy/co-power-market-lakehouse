"""Contract-validating Kafka consumer with idempotent silver writes and a dead-letter topic."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Any

from copower.lakehouse import export_silver_snapshot, upsert_silver_events
from copower.settings import settings
from copower.streaming.schema import validate_event

LOGGER = logging.getLogger(__name__)
TOPIC = "xm.market.hourly"
BATCH_SIZE = 2_000
ALLOWED_LATENESS = timedelta(hours=24)


def decode_event(raw: bytes) -> dict[str, Any]:
    """Decode and validate one message; raise ValueError when it breaks the contract."""
    # Confluent's JSON Schema wire format is a 5-byte magic/schema-id prefix before the JSON.
    payload = raw[5:] if len(raw) >= 5 and raw[0] == 0 else raw
    event = json.loads(payload.decode("utf-8"))
    validate_event(event)
    return dict(event)


def consume_events(max_messages: int | None = None) -> int:
    """Consume contract-validated messages and commit offsets only after the Delta write."""
    try:
        from confluent_kafka import Consumer, Producer
    except ImportError as exc:
        raise RuntimeError("install the streaming extra with `uv sync --extra streaming`") from exc
    bootstrap = {"bootstrap.servers": settings.kafka_bootstrap_servers}
    consumer = Consumer(
        {
            **bootstrap,
            "group.id": "copower-silver-v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dead_letter = Producer({**bootstrap, "enable.idempotence": True, "acks": "all"})
    consumer.subscribe([TOPIC])
    return run_consumer(consumer, dead_letter, max_messages)


def run_consumer(consumer: Any, dead_letter: Any, max_messages: int | None = None) -> int:
    """Run the consume loop over an already subscribed consumer.

    Only a message that cannot be decoded goes to the dead-letter topic. A failed write stops
    the consumer with its offsets uncommitted, so the same messages are read again later.
    """
    handled = late = 0
    pending: list[dict[str, Any]] = []
    watermark: datetime | None = None

    def flush() -> None:
        if pending:
            upsert_silver_events(pending, export_snapshot=False)
            consumer.commit(asynchronous=False)
            LOGGER.info("Events merged", extra={"events": len(pending), "late_so_far": late})
            pending.clear()

    try:
        while max_messages is None or handled < max_messages:
            message = consumer.poll(1.0)
            if message is None:
                if pending:
                    # The topic went quiet: publish what arrived to the snapshot readers use.
                    flush()
                    export_silver_snapshot()
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            raw = message.value() or b""
            handled += 1
            try:
                event = decode_event(raw)
            except ValueError as exc:
                flush()
                _send_to_dead_letter(dead_letter, message.key() or b"", raw, str(exc))
                consumer.commit(message=message, asynchronous=False)
                continue
            # Late events are counted but still merged: the natural key keeps them idempotent.
            event_time = datetime.fromisoformat(event["timestamp"])
            if watermark is not None and event_time < watermark - ALLOWED_LATENESS:
                late += 1
            watermark = max(event_time, watermark) if watermark else event_time
            pending.append(event)
            if len(pending) >= BATCH_SIZE:
                flush()
        flush()
        export_silver_snapshot()
    finally:
        consumer.close()
    return handled


def _send_to_dead_letter(producer: Any, key: bytes, raw: bytes, reason: str) -> None:
    """Publish a rejected message with its reason, or stop if the broker did not take it."""
    body = {"reason": reason, "payload": raw.decode("utf-8", errors="replace")}
    producer.produce(f"{TOPIC}.dlq", key=key, value=json.dumps(body).encode())
    if producer.flush(10):
        raise RuntimeError("the dead-letter topic did not confirm the message")
