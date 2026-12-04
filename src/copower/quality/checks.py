"""Deterministic validations for conformed market events."""

from __future__ import annotations

from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
from typing import Any


def validate_events(events: list[dict[str, Any]]) -> dict[str, int]:
    """Raise on key, uniqueness, range, or required-value violations; return row counts."""
    keys = [(e.get("metric"), e.get("timestamp"), e.get("entity_id")) for e in events]
    if any(None in key or "" in key for key in keys):
        raise ValueError("event key fields must be populated")
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate (metric, timestamp, entity_id) keys")
    for event in events:
        value = float(event["value"])
        if event["metric"] == "PrecBolsNaci" and value < 0:
            raise ValueError("spot price must be >= 0")
        if event["metric"] in {"DemaCome", "DemaReal"} and value <= 0:
            raise ValueError("demand must be > 0")
        if (
            event["metric"] in {"Gene", "VoluUtilDiarEner", "AporEner", "AporEnerMediHist"}
            and value < 0
        ):
            raise ValueError(f"{event['metric']} must be >= 0")
        if event["metric"] in {"PorcVoluUtilDiar", "PorcApor"} and not 0 <= value <= 100:
            raise ValueError(f"{event['metric']} must be between 0 and 100")
    return dict(Counter(str(e["metric"]) for e in events))


def completeness(rows_by_entity_day: dict[tuple[str, str], list[int]]) -> list[tuple[str, str]]:
    """Return hourly entity-days that do not contain exactly 24 distinct hour indexes."""
    return sorted(
        key
        for key, hours in rows_by_entity_day.items()
        if len(set(hours)) != 24 or set(hours) != set(range(24))
    )


def daily_count_anomalies(events: list[dict[str, Any]]) -> list[tuple[str, str, int]]:
    """Flag metric-day row counts far from that metric's median daily count."""
    counts: Counter[tuple[str, str]] = Counter(
        (str(row["metric"]), str(row["date"])) for row in events
    )
    by_metric: dict[str, list[int]] = defaultdict(list)
    for (metric, _), count in counts.items():
        by_metric[metric].append(count)
    baselines = {metric: median(values) for metric, values in by_metric.items()}
    anomalies = []
    for (metric, day), count in counts.items():
        baseline = baselines[metric]
        if len(by_metric[metric]) >= 7 and abs(count - baseline) > max(
            3 * baseline * 0.25, baseline * 0.5
        ):
            anomalies.append((metric, day, count))
    return sorted(anomalies)


def _fetch_scalar(connection: Any, query: str) -> Any:
    result = connection.execute(query).fetchone()
    return result[0] if result is not None else None


def validate_snapshot(parquet_path: Path, freshness_limit_hours: float = 72) -> dict[str, Any]:
    """Run scalable key, range, completeness, freshness and daily-count checks in DuckDB."""
    import duckdb

    connection = duckdb.connect()
    path = str(parquet_path).replace("'", "''")
    source = f"read_parquet('{path}')"
    row_counts = dict(
        connection.execute(f"select metric, count(*) from {source} group by metric").fetchall()
    )
    duplicate_keys = _fetch_scalar(
        connection,
        f"""
        select count(*) from (
          select metric, timestamp, entity_id from {source}
          group by metric, timestamp, entity_id having count(*) > 1
        )
    """,
    )
    invalid_keys = _fetch_scalar(
        connection,
        f"""
        select count(*) from {source}
        where metric is null or trim(metric) = '' or timestamp is null or entity_id is null or trim(entity_id) = ''
    """,
    )
    invalid_ranges = _fetch_scalar(
        connection,
        f"""
        select count(*) from {source} where
          (metric = 'PrecBolsNaci' and value < 0) or
          (metric in ('DemaCome', 'DemaReal') and value <= 0) or
          (metric in ('Gene', 'VoluUtilDiarEner', 'AporEner', 'AporEnerMediHist') and value < 0) or
          (metric in ('PorcVoluUtilDiar', 'PorcApor') and (value < 0 or value > 100))
    """,
    )
    incomplete_hours = _fetch_scalar(
        connection,
        f"""
        select count(*) from (
          select metric, entity_id, date, count(distinct hour) as hours
          from {source}
          where metric in ('PrecBolsNaci', 'DemaCome', 'Gene') and cast(date as date) < current_date
          group by metric, entity_id, date
          having hours <> 24 or min(hour) <> 0 or max(hour) <> 23
        )
    """,
    )
    freshness = dict(
        connection.execute(f"""
        select metric, round(epoch(current_timestamp - max(cast(timestamp as timestamptz))) / 3600, 1)
        from {source} group by metric
    """).fetchall()
    )
    stale = {
        metric: hours
        for metric, hours in freshness.items()
        if hours is None or hours > freshness_limit_hours
    }
    anomalies = _fetch_scalar(
        connection,
        f"""
        with daily as (
          select metric, cast(date as date) as event_date, count(*) as row_count
          from {source} group by metric, cast(date as date)
        ), baseline as (
          select metric, median(row_count) as typical, count(*) as days
          from daily group by metric
        )
        select count(*) from daily join baseline using (metric)
        where days >= 7 and abs(row_count - typical) > greatest(typical * 0.5, typical * 0.75)
    """,
    )
    connection.close()
    errors = []
    if duplicate_keys:
        errors.append(f"{duplicate_keys} duplicate natural keys")
    if invalid_keys:
        errors.append(f"{invalid_keys} rows have empty key fields")
    if invalid_ranges:
        errors.append(f"{invalid_ranges} values violate allowed ranges")
    if incomplete_hours:
        errors.append(f"{incomplete_hours} hourly entity-days do not have 24 observations")
    if stale:
        errors.append(f"stale metrics exceed {freshness_limit_hours} hours: {stale}")
    return {
        "passed": not errors,
        "row_counts": row_counts,
        "duplicate_keys": duplicate_keys,
        "invalid_key_rows": invalid_keys,
        "invalid_range_rows": invalid_ranges,
        "incomplete_hourly_entity_days": incomplete_hours,
        "freshness_hours": freshness,
        "stale_metrics": stale,
        "daily_count_anomalies": anomalies,
        "errors": errors,
    }
