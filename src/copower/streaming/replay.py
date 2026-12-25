"""Historical replay producer; it is a simulation, not an XM real-time feed."""

from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path

from copower.ingest.xm import iter_bronze_records
from copower.settings import settings
from copower.transform import (
    deduplicate_events,
    enrich_resource_metadata,
    normalize_response,
    rolling_price_features,
)


def replay_bronze(speed: float = 3600.0) -> int:
    """Publish normalized hourly events to `xm.market.hourly` in timestamp order."""
    if speed <= 0:
        raise ValueError("speed must be greater than zero")
    try:
        from confluent_kafka import SerializingProducer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.json_schema import JSONSerializer
        from confluent_kafka.serialization import StringSerializer
    except ImportError as exc:
        raise RuntimeError("install the streaming extra with `uv sync --extra streaming`") from exc
    schema_client = SchemaRegistryClient({"url": settings.schema_registry_url})
    schema = Path(__file__).with_name("market-event.schema.json").read_text(encoding="utf-8")
    producer = SerializingProducer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": JSONSerializer(schema, schema_client),
        }
    )
    events = []
    for record in iter_bronze_records(settings.data_dir):
        meta = record["metric"]
        from copower.ingest.xm import Metric

        metric = Metric(**meta)
        if metric.metric_type == "HourlyEntities":
            events.extend(
                normalize_response(metric, record["response"], record.get("retrieved_at"))
            )
    enrich_resource_metadata(
        events, settings.data_dir / "lakehouse" / "bronze" / "dimensions" / "resources.json"
    )
    # Overlapping windows repeat hours; stable sorting leaves the last download at the end.
    events.sort(key=lambda e: e["retrieved_at"] or "")
    events = deduplicate_events(events)
    price_features = {row["timestamp"]: row for row in rolling_price_features(events)}
    for event in events:
        if event["metric"] == "PrecBolsNaci":
            event.update(
                {
                    key: value
                    for key, value in price_features[event["timestamp"]].items()
                    if key in {"trailing_24h_mean", "price_spike"}
                }
            )
    last_ts: datetime | None = None
    count = 0
    for event in events:
        event_ts = datetime.fromisoformat(event["timestamp"])
        if last_ts:
            time.sleep(max(0.0, (event_ts - last_ts).total_seconds()) / speed)
        producer.produce(
            "xm.market.hourly",
            value=event,
            key=(f"{event['metric']}|{event['timestamp']}|{event['entity_id']}"),
        )
        producer.poll(0)
        last_ts = event_ts
        count += 1
    producer.flush(30)
    return count
