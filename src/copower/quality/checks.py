"""Deterministic validations for conformed market events."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
from typing import Any

from copower.settings import settings

# Same rule as `preliminary_demand_ratio` in dbt_project.yml.
PRELIMINARY_DEMAND_RATIO = 0.6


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
        if event["metric"] in {"Gene", "AporEner", "AporEnerMediHist"} and value < 0:
            raise ValueError(f"{event['metric']} must be >= 0")
        if event["metric"] == "PorcVoluUtilDiar" and not 0 <= value <= 110:
            raise ValueError("PorcVoluUtilDiar must be between 0 and 110")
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
        if len(by_metric[metric]) >= 7 and abs(count - baseline) > 0.75 * baseline:
            anomalies.append((metric, day, count))
    return sorted(anomalies)


def _fetch_scalar(connection: Any, query: str) -> Any:
    result = connection.execute(query).fetchone()
    return result[0] if result is not None else None


def validate_snapshot(parquet_path: Path, freshness_limit_hours: float = 120) -> dict[str, Any]:
    """Run key, range, completeness, freshness and publication checks in DuckDB.

    Errors mean the table is wrong and stop the pipeline. Warnings describe the source: XM being
    late or still correcting a day is normal and must not block the rest of the data.
    """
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
          (metric in ('Gene', 'AporEner', 'AporEnerMediHist') and value < 0) or
          (metric = 'PorcVoluUtilDiar' and (value < 0 or value > 110))
    """,
    )
    # XM measures useful volume from the minimum technical level, so a reservoir below that
    # level is slightly negative. It is a real reading, worth seeing but not an error.
    below_minimum = _fetch_scalar(
        connection,
        f"select count(*) from {source} where metric = 'VoluUtilDiarEner' and value < 0",
    )
    # A percentage stored as a fraction passes any 0-100 check, but its median does not.
    fraction_percentages = _fetch_scalar(
        connection,
        f"""
        select count(*) from (
          select metric from {source} where metric = 'PorcVoluUtilDiar'
          group by metric having median(value) <= 1.5
        )
    """,
    )
    missing_days = _fetch_scalar(
        connection,
        f"""
        select coalesce(sum(expected - observed), 0) from (
          select date_diff('day', min(cast(date as date)), max(cast(date as date))) + 1 as expected,
                 count(distinct cast(date as date)) as observed
          from {source} where metric in ('PrecBolsNaci', 'DemaCome', 'PorcVoluUtilDiar')
          group by metric
        )
    """,
    )
    preliminary = [
        str(row[0])
        for row in connection.execute(f"""
        with daily as (
          select cast(date as date) as day, sum(value) as total
          from {source} where metric = 'DemaCome' group by day
        ), compared as (
          select day, total, median(total) over (
            order by day rows between 28 preceding and 1 preceding) as typical
          from daily
        )
        select day from compared where total < {PRELIMINARY_DEMAND_RATIO} * typical order by day
    """).fetchall()
    ]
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
        where days >= 7 and abs(row_count - typical) > typical * 0.75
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
    if missing_days:
        errors.append(f"{missing_days} whole days are missing from the national series")
    if fraction_percentages:
        errors.append("reservoir percentages are stored as fractions")
    warnings = []
    if stale:
        days = freshness_limit_hours / 24
        warnings.append(f"no data in the last {days:g} days for: {', '.join(sorted(stale))}")
    if preliminary:
        warnings.append(f"XM has only published part of the demand of: {', '.join(preliminary)}")
    if below_minimum:
        warnings.append(f"{below_minimum} reservoir readings are below the minimum technical level")
    return {
        "passed": not errors,
        "row_counts": row_counts,
        "duplicate_keys": duplicate_keys,
        "invalid_key_rows": invalid_keys,
        "invalid_range_rows": invalid_ranges,
        "incomplete_hourly_entity_days": incomplete_hours,
        "missing_days": int(missing_days),
        "preliminary_demand_days": preliminary,
        "readings_below_minimum_level": below_minimum,
        "freshness_hours": freshness,
        "stale_metrics": stale,
        "daily_count_anomalies": anomalies,
        "errors": errors,
        "warnings": warnings,
    }


def write_quality_report(data_dir: Path | None = None) -> dict[str, Any]:
    """Check the silver snapshot and store the report the dashboard shows."""
    root = data_dir or settings.data_dir
    snapshot = root / "lakehouse" / "silver_parquet" / "market_events.parquet"
    report: dict[str, Any] = (
        validate_snapshot(snapshot)
        if snapshot.exists()
        else {"passed": False, "errors": ["the silver snapshot is missing"], "warnings": []}
    )
    root.mkdir(parents=True, exist_ok=True)
    (root / "data_quality.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )
    return report
