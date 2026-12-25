"""Normalize XM wide hourly and long daily responses into conformed event rows."""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any

import holidays

from copower.ingest.xm import Metric

UTC_MINUS_FIVE = timezone(timedelta(hours=-5))
COLOMBIA_HOLIDAYS = holidays.country_holidays("CO")

# Catalog unit -> (silver unit, factor). XM's catalog says "%" but the API returns fractions
# (0.67 for a system that is 67% full), so percentages need scaling as much as energy does.
UNIT_CONVERSIONS: dict[str, tuple[str, float]] = {
    "kWh": ("GWh", 1e-6),
    "%": ("%", 100.0),
}


def convert_unit(raw_value: Any, catalog_unit: str) -> tuple[float, str]:
    """Return the value and unit stored in silver for one raw XM number."""
    unit, factor = UNIT_CONVERSIONS.get(catalog_unit, (catalog_unit, 1.0))
    # Rounding removes binary noise such as 66.93950000000001 without losing XM's precision.
    return round(float(raw_value) * factor, 9), unit


def normalize_response(
    metric: Metric, payload: dict[str, Any], retrieved_at: str | None = None
) -> list[dict[str, Any]]:
    """Convert observed XM response shapes to one row per timestamp and entity.

    `retrieved_at` travels with every row so a later download always beats an earlier one,
    whatever order the bronze files are processed in.
    """
    rows: list[dict[str, Any]] = []
    collection_key = "HourlyEntities" if metric.metric_type == "HourlyEntities" else "DailyEntities"
    for item in payload.get("Items", []):
        item_date = date.fromisoformat(item["Date"])
        is_holiday = item_date in COLOMBIA_HOLIDAYS
        for entity in item.get(collection_key, []):
            values = entity.get("Values", {})
            # XM uses generic Id values such as "Embalse" and carries the actual
            # reservoir/river name in Name; hourly resource codes appear in Values.code.
            entity_id = str(values.get("code", entity.get("Name", entity.get("Id", "Sistema"))))
            entity_name = str(entity.get("Name", values.get("code", entity_id)))
            if collection_key == "HourlyEntities":
                samples: Iterable[tuple[str | None, Any]] = (
                    (key, val) for key, val in values.items() if key.startswith("Hour")
                )
            else:
                samples = [(None, entity.get("Value"))]
            for hour_key, raw_value in samples:
                if raw_value is None or raw_value == "":
                    continue
                hour = int(hour_key[-2:]) - 1 if hour_key else 0
                local_ts = datetime.combine(item_date, time(hour=hour), tzinfo=UTC_MINUS_FIVE)
                value, unit = convert_unit(raw_value, metric.units)
                rows.append(
                    {
                        "metric": metric.metric_id,
                        "timestamp": local_ts.isoformat(),
                        "entity_type": metric.entity,
                        "entity_id": entity_id,
                        "entity_name": entity_name,
                        "value": value,
                        "unit": unit,
                        "date": item_date.isoformat(),
                        "hour": hour,
                        "is_holiday": is_holiday,
                        "technology": "",
                        "resource_type": "",
                        "energy_source": "",
                        "region": "",
                        "retrieved_at": retrieved_at,
                    }
                )
    return rows


def deduplicate_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the last seen version of each metric, timestamp, and entity key, in time order."""
    unique: dict[tuple[str, str, str], dict[str, Any]] = {}
    for event in events:
        key = (str(event["metric"]), str(event["timestamp"]), str(event["entity_id"]))
        unique[key] = event
    return sorted(
        unique.values(), key=lambda row: (row["timestamp"], row["metric"], row["entity_id"])
    )


def enrich_resource_metadata(
    events: list[dict[str, Any]], dimension_path: Path
) -> list[dict[str, Any]]:
    """Join generation codes to XM's resource catalog fields when the snapshot is present."""
    path = Path(dimension_path)
    if not path.exists():
        return events
    dimension_record = json.loads(path.read_text(encoding="utf-8"))
    resources = {
        str(item["Values"]["Code"]): item["Values"]
        for entry in dimension_record["response"].get("Items", [])
        for item in entry.get("ListEntities", [])
    }
    technology_map = {
        "HIDRAULICA": "hydro",
        "TERMICA": "thermal",
        "SOLAR": "solar",
        "EOLICA": "wind",
    }
    for event in events:
        if event["metric"] == "Gene":
            detail = resources.get(event["entity_id"], {})
            event["entity_name"] = str(detail.get("Name", event["entity_name"]))
            event["resource_type"] = str(detail.get("Type", ""))
            event["energy_source"] = str(detail.get("EnerSource", ""))
            event["technology"] = technology_map.get(
                event["resource_type"].upper(), event["energy_source"].lower()
            )
    return events


def rolling_price_features(events: list[dict[str, Any]], k: float = 2.0) -> list[dict[str, Any]]:
    """Add a trailing 24-observation mean and a past-only k-sigma spike flag."""
    prices = sorted(
        (e for e in events if e["metric"] == "PrecBolsNaci"), key=lambda e: e["timestamp"]
    )
    output = []
    history: list[float] = []
    for event in prices:
        mean = sum(history[-24:]) / 24 if len(history) >= 24 else None
        if len(history) >= 24:
            prior = history[-24:]
            avg = sum(prior) / len(prior)
            sigma = (sum((v - avg) ** 2 for v in prior) / len(prior)) ** 0.5
            spike = event["value"] > avg + k * sigma
        else:
            spike = False
        output.append({**event, "trailing_24h_mean": mean, "price_spike": spike})
        history.append(float(event["value"]))
    return output


def mark_late_events(
    events: list[dict[str, Any]], allowed_lateness_hours: int = 24
) -> list[dict[str, Any]]:
    """Flag records arriving beyond the allowed delay behind the event-time maximum."""
    if allowed_lateness_hours < 0:
        raise ValueError("allowed_lateness_hours must be non-negative")
    maximum: datetime | None = None
    result = []
    threshold = timedelta(hours=allowed_lateness_hours)
    for event in events:
        event_time = datetime.fromisoformat(str(event["timestamp"]))
        is_late = maximum is not None and event_time < maximum - threshold
        result.append({**event, "late_event": is_late})
        maximum = max(event_time, maximum) if maximum else event_time
    return result
