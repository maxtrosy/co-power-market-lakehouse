import json

import pytest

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
