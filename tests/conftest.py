"""Shared helpers: an isolated data directory and small XM-shaped bronze windows."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pytest

from copower.ingest.xm import Metric
from copower.settings import settings

PRICE = Metric("PrecBolsNaci", "Precio", "Sistema", 31, "HourlyEntities", "COP/kWh", "")
DEMAND = Metric("DemaCome", "Demanda", "Sistema", 31, "HourlyEntities", "kWh", "")
LEVEL = Metric("PorcVoluUtilDiar", "Volumen %", "Sistema", 31, "DailyEntities", "%", "")
INFLOW = Metric("AporEner", "Aportes", "Rio", 31, "DailyEntities", "kWh", "")
NORMAL_INFLOW = Metric("AporEnerMediHist", "Media", "Rio", 31, "DailyEntities", "kWh", "")


@pytest.fixture
def data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point every setting at a temporary local lakehouse."""
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    monkeypatch.setattr(settings, "lakehouse_uri", str(tmp_path / "lakehouse"))
    monkeypatch.setattr(settings, "minio_bronze_upload", False)
    return tmp_path


def hourly(day: str, value: float) -> dict[str, Any]:
    """Return one day of a national hourly series, as XM sends it."""
    hours = {f"Hour{hour:02d}": str(value) for hour in range(1, 25)}
    return {
        "Date": day,
        "HourlyEntities": [{"Id": "Sistema", "Values": {"code": "Sistema", **hours}}],
    }


def daily(day: str, values: dict[str, float]) -> dict[str, Any]:
    """Return one day of a daily series with one entry per entity."""
    return {
        "Date": day,
        "DailyEntities": [
            {"Id": "Entidad", "Name": name, "Value": str(value)} for name, value in values.items()
        ],
    }


def land_window(
    root: Path, metric: Metric, name: str, items: list[dict[str, Any]], retrieved_at: str
) -> Path:
    """Write one bronze window with the metadata the ingestion adds."""
    path = root / "lakehouse" / "bronze" / metric.metric_id / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "metric": asdict(metric),
        "retrieved_at": retrieved_at,
        "response": {"Items": items},
    }
    path.write_text(json.dumps(record), encoding="utf-8")
    return path
