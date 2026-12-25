from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from copower.quality.checks import completeness, validate_snapshot


def test_completeness_uses_dst_free_24_hours() -> None:
    assert completeness({("x", "2024-01-01"): list(range(24))}) == []
    assert completeness({("x", "2024-01-01"): list(range(23))}) == [("x", "2024-01-01")]


def demand_rows(days: pd.DatetimeIndex, value: float = 8.0) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for day in days:
        for hour in range(24):
            local = day + pd.Timedelta(hour, unit="h")
            rows.append(
                {
                    "metric": "DemaCome",
                    "timestamp": f"{local.isoformat()}-05:00",
                    "entity_id": "Sistema",
                    "date": day.date().isoformat(),
                    "hour": hour,
                    "value": value,
                }
            )
    return rows


def report_for(rows: list[dict[str, object]], path: Path) -> dict[str, Any]:
    pq.write_table(pa.Table.from_pylist(rows), path)
    return validate_snapshot(path)


def test_an_old_but_correct_snapshot_passes_with_a_warning(tmp_path: Path) -> None:
    days = pd.date_range("2024-01-01", periods=7, freq="D")
    report = report_for(demand_rows(days), tmp_path / "events.parquet")
    assert report["row_counts"] == {"DemaCome": 168}
    assert report["passed"]
    assert report["warnings"] == ["no data in the last 5 days for: DemaCome"]


def test_a_skipped_day_is_an_error(tmp_path: Path) -> None:
    days = pd.date_range("2024-01-01", periods=7, freq="D").delete(3)
    report = report_for(demand_rows(days), tmp_path / "events.parquet")
    assert report["missing_days"] == 1
    assert not report["passed"]


def test_a_half_published_day_is_a_warning(tmp_path: Path) -> None:
    days = pd.date_range("2024-01-01", periods=30, freq="D")
    rows = demand_rows(days[:-1]) + demand_rows(days[-1:], value=1.9)
    report = report_for(rows, tmp_path / "events.parquet")
    assert report["preliminary_demand_days"] == ["2024-01-30"]
    assert report["passed"]


def test_percentages_stored_as_fractions_are_an_error(tmp_path: Path) -> None:
    rows = [
        {**row, "metric": "PorcVoluUtilDiar", "value": 0.67}
        for row in demand_rows(pd.date_range("2024-01-01", periods=7, freq="D"))
        if row["hour"] == 0
    ]
    report = report_for(rows, tmp_path / "events.parquet")
    assert report["errors"] == ["reservoir percentages are stored as fractions"]
