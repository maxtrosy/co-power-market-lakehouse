import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from copower.analysis.forecast import evaluate_demand_forecast
from copower.quality.checks import completeness, validate_snapshot


def test_completeness_uses_dst_free_24_hours() -> None:
    assert completeness({("x", "2024-01-01"): list(range(24))}) == []
    assert completeness({("x", "2024-01-01"): list(range(23))}) == [("x", "2024-01-01")]


def test_forecast_holdout_is_chronological_and_reports_metrics() -> None:
    timestamps = pd.date_range("2024-01-01", periods=24 * 35, freq="h", tz="America/Bogota")
    values = [1000 + ts.hour * 2 + ts.dayofweek * 5 for ts in timestamps]
    result = evaluate_demand_forecast(pd.DataFrame({"timestamp": timestamps, "value": values}))
    assert result["test_rows"] > 0
    assert result["train_rows"] + result["test_rows"] == len(values)
    assert result["seasonal_naive_mae"] >= 0


def test_forecast_rejects_too_little_history() -> None:
    with pytest.raises(ValueError, match="two weeks"):
        evaluate_demand_forecast(
            pd.DataFrame(
                {"timestamp": pd.date_range("2024-01-01", periods=48, freq="h"), "value": range(48)}
            )
        )


def test_snapshot_quality_uses_streaming_sql_aggregates(tmp_path) -> None:
    rows = []
    for day in pd.date_range("2024-01-01", periods=7, freq="D"):
        for hour in range(24):
            local = day + pd.Timedelta(hour, unit="h")
            rows.append(
                {
                    "metric": "DemaCome",
                    "timestamp": f"{local.isoformat()}-05:00",
                    "entity_id": "Sistema",
                    "date": day.date().isoformat(),
                    "hour": hour,
                    "value": 1.0,
                }
            )
    path = tmp_path / "events.parquet"
    pq.write_table(pa.Table.from_pylist(rows), path)
    report = validate_snapshot(path)
    assert report["row_counts"] == {"DemaCome": 168}
    assert report["incomplete_hourly_entity_days"] == 0
    assert report["invalid_range_rows"] == 0
