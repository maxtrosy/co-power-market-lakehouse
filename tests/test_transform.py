from datetime import datetime, timedelta, timezone

from copower.ingest.xm import Metric
from copower.lakehouse import upsert_silver_events
from copower.quality.checks import validate_events
from copower.settings import settings
from copower.transform import (
    deduplicate_events,
    mark_late_events,
    normalize_response,
    rolling_price_features,
)


def test_hourly_normalization_uses_colombia_offset_and_hour_indexes() -> None:
    metric = Metric("PrecBolsNaci", "Precio", "Sistema", 31, "HourlyEntities", "COP/kWh", "")
    payload = {
        "Items": [
            {
                "Date": "2024-01-01",
                "HourlyEntities": [
                    {
                        "Id": "Sistema",
                        "Values": {"code": "Sistema", "Hour01": "120.5", "Hour24": "150"},
                    }
                ],
            }
        ]
    }
    rows = normalize_response(metric, payload)
    assert rows[0]["timestamp"] == "2024-01-01T00:00:00-05:00"
    assert rows[1]["hour"] == 23
    assert rows[1]["value"] == 150
    assert rows[0]["is_holiday"]


def test_daily_normalization_and_idempotent_key() -> None:
    metric = Metric("VoluUtilDiarEner", "Volumen", "Embalse", 31, "DailyEntities", "kWh", "")
    payload = {
        "Items": [
            {
                "Date": "2024-01-01",
                "DailyEntities": [{"Id": "Embalse", "Name": "RESERVOIR A", "Value": 10}],
            }
        ]
    }
    rows = normalize_response(metric, payload)
    assert rows[0]["entity_name"] == "RESERVOIR A"
    assert rows[0]["entity_id"] == "RESERVOIR A"
    assert rows[0]["value"] == 0.00001
    assert rows[0]["unit"] == "GWh"
    assert rows[0]["timestamp"] == "2024-01-01T00:00:00-05:00"
    assert deduplicate_events(rows + rows) == rows
    assert validate_events(rows) == {"VoluUtilDiarEner": 1}


def test_rolling_features_use_prior_observations_only() -> None:
    values = [10] * 24 + [100]
    start = datetime(2024, 1, 1, tzinfo=timezone(timedelta(hours=-5)))
    rows = [
        {
            "metric": "PrecBolsNaci",
            "timestamp": (start + timedelta(hours=i)).isoformat(),
            "entity_id": "Sistema",
            "value": float(value),
        }
        for i, value in enumerate(values)
    ]
    result = rolling_price_features(rows)
    assert result[0]["trailing_24h_mean"] is None
    assert result[24]["trailing_24h_mean"] == 10
    assert result[24]["price_spike"]


def test_late_event_watermark_flags_without_dropping_records() -> None:
    rows = [
        {"timestamp": "2024-01-01T00:00:00-05:00"},
        {"timestamp": "2024-01-03T00:00:00-05:00"},
        {"timestamp": "2024-01-01T00:00:00-05:00"},
    ]
    marked = mark_late_events(rows)
    assert [row["late_event"] for row in marked] == [False, False, True]


def test_delta_upsert_is_idempotent(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(settings, "lakehouse_uri", str(tmp_path / "delta"))
    row = {
        "metric": "PrecBolsNaci",
        "timestamp": "2024-01-01T00:00:00-05:00",
        "entity_type": "Sistema",
        "entity_id": "Sistema",
        "entity_name": "Sistema",
        "value": 100.0,
        "unit": "COP/kWh",
        "date": "2024-01-01",
        "hour": 0,
        "is_holiday": True,
        "technology": "",
        "resource_type": "",
        "energy_source": "",
        "region": "",
    }
    upsert_silver_events([row], tmp_path)
    upsert_silver_events([row], tmp_path)
    from deltalake import DeltaTable

    assert (
        DeltaTable(str(tmp_path / "delta" / "silver" / "market_events")).to_pyarrow_table().num_rows
        == 1
    )


def test_delta_append_merges_a_new_schema_field(tmp_path) -> None:
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    table_path = str(tmp_path / "schema-evolution")
    write_deltalake(table_path, pa.table({"id": [1], "value": [10.0]}))
    write_deltalake(
        table_path,
        pa.table({"id": [2], "value": [12.0], "technology": ["hydro"]}),
        mode="append",
        schema_mode="merge",
    )
    table = DeltaTable(table_path).to_pyarrow_table()
    assert "technology" in table.column_names
    assert table.num_rows == 2
