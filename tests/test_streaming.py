import json

import pytest

from copower.lakehouse import open_silver
from copower.streaming import consume
from copower.streaming.consume import run_consumer
from copower.streaming.schema import SCHEMA_PATH, validate_event


def test_schema_accepts_event_and_rejects_invalid_message() -> None:
    contract = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    required = contract["required"]
    assert set(required) >= {"metric", "timestamp", "entity_id", "value"}
    valid = {
        "metric": "PrecBolsNaci",
        "timestamp": "2024-01-01T00:00:00-05:00",
        "entity_type": "Sistema",
        "entity_id": "Sistema",
        "entity_name": "Sistema",
        "value": 100,
        "unit": "COP/kWh",
        "date": "2024-01-01",
        "hour": 0,
        "technology": "",
        "resource_type": "",
        "energy_source": "",
    }
    validate_event(valid)
    with pytest.raises(ValueError):
        validate_event({**valid, "value": "not numeric"})
    with pytest.raises(ValueError):
        validate_event({**valid, "timestamp": "yesterday"})


class FakeMessage:
    def __init__(self, body: bytes) -> None:
        self.body = body

    def value(self) -> bytes:
        return self.body

    def key(self) -> bytes:
        return b"key"

    def error(self) -> None:
        return None


class FakeBroker:
    """Stand in for both the consumer and the dead-letter producer."""

    def __init__(self, bodies: list[bytes]) -> None:
        self.messages = [FakeMessage(body) for body in bodies]
        self.commits = 0
        self.rejected: list[str] = []

    def poll(self, _: float) -> FakeMessage | None:
        return self.messages.pop(0) if self.messages else None

    def commit(self, **_: object) -> None:
        self.commits += 1

    def produce(self, _: str, key: bytes, value: bytes) -> None:
        self.rejected.append(json.loads(value)["payload"])

    def flush(self, _: float) -> int:
        return 0

    def close(self) -> None:
        return None


def price_event(hour: int) -> bytes:
    event = {
        "metric": "PrecBolsNaci",
        "timestamp": f"2024-01-01T{hour:02d}:00:00-05:00",
        "entity_type": "Sistema",
        "entity_id": "Sistema",
        "entity_name": "Sistema",
        "value": 100.0,
        "unit": "COP/kWh",
        "date": "2024-01-01",
        "hour": hour,
        "retrieved_at": "2024-02-01T00:00:00+00:00",
    }
    return json.dumps(event).encode()


def test_only_broken_messages_go_to_the_dead_letter_topic(data_dir) -> None:
    broker = FakeBroker([price_event(0), b"not json", b"\x00\x00\x00\x00\x01" + price_event(1)])
    assert run_consumer(broker, broker, max_messages=3) == 3
    assert broker.rejected == ["not json"]
    table = open_silver()
    assert table is not None
    assert table.to_pyarrow_table().num_rows == 2


def test_a_failed_write_keeps_offsets_and_does_not_blame_the_message(data_dir, monkeypatch) -> None:
    def broken_write(*_: object, **__: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(consume, "upsert_silver_events", broken_write)
    broker = FakeBroker([price_event(0)])
    with pytest.raises(OSError, match="disk full"):
        run_consumer(broker, broker, max_messages=1)
    assert broker.commits == 0
    assert broker.rejected == []
