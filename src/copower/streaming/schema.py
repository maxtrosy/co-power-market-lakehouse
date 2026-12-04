"""Pure JSON Schema validation helper for the streaming data contract."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

SCHEMA_PATH = Path(__file__).with_name("market-event.schema.json")


def validate_event(event: Any) -> None:
    """Raise a readable ValueError when an event does not satisfy the registered contract."""
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    errors = sorted(
        Draft202012Validator(schema, format_checker=FormatChecker()).iter_errors(event),
        key=lambda error: list(error.path),
    )
    if errors:
        details = "; ".join(error.message for error in errors)
        raise ValueError(details)
    try:
        timestamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
        date.fromisoformat(event["date"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"invalid event date or timestamp: {exc}") from exc
    if timestamp.utcoffset() is None:
        raise ValueError("event timestamp must include a timezone offset")
