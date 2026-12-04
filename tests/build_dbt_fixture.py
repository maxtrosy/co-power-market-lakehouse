"""Create the compact Parquet and ONI inputs used by the CI dbt build."""

from __future__ import annotations

import csv
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def main() -> None:
    fixture_dir = Path("tests/fixtures")
    fixture_dir.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            "metric": "PrecBolsNaci",
            "timestamp": "2024-01-01T00:00:00-05:00",
            "entity_type": "Sistema",
            "entity_id": "Sistema",
            "entity_name": "Sistema",
            "value": 100.0,
            "unit": "COP/kWh",
            "date": "2024-01-01",
            "hour": 0,
            "technology": "",
            "is_holiday": True,
            "region": "",
        },
        {
            "metric": "DemaCome",
            "timestamp": "2024-01-01T00:00:00-05:00",
            "entity_type": "Sistema",
            "entity_id": "Sistema",
            "entity_name": "Sistema",
            "value": 0.001,
            "unit": "GWh",
            "date": "2024-01-01",
            "hour": 0,
            "technology": "",
            "is_holiday": True,
            "region": "",
        },
        {
            "metric": "VoluUtilDiarEner",
            "timestamp": "2024-01-01T00:00:00-05:00",
            "entity_type": "Embalse",
            "entity_id": "A",
            "entity_name": "A",
            "value": 0.0005,
            "unit": "GWh",
            "date": "2024-01-01",
            "hour": 0,
            "technology": "",
            "is_holiday": True,
            "region": "",
        },
    ]
    pq.write_table(pa.Table.from_pylist(rows), fixture_dir / "market_events.parquet")
    with (fixture_dir / "oni.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["year", "season", "oni", "month", "timestamp"])
        writer.writeheader()
        writer.writerow(
            {"year": 2024, "season": "DJF", "oni": 1.2, "month": 1, "timestamp": "2024-01-01"}
        )


if __name__ == "__main__":
    main()
