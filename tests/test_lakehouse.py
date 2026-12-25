from datetime import date
from pathlib import Path

import duckdb
from conftest import DEMAND, PRICE, hourly, land_window

from copower import lakehouse
from copower.lakehouse import build_silver, open_silver, snapshot_path, upsert_silver_events

EARLY = "2024-02-01T12:00:00+00:00"
LATE = "2024-03-01T12:00:00+00:00"


def stored(root: Path) -> dict[tuple[str, date], tuple[int, float]]:
    rows = duckdb.sql(
        f"select metric, date, count(*), avg(value) from '{snapshot_path(root).as_posix()}' "
        "group by all"
    ).fetchall()
    return {(metric, day): (count, value) for metric, day, count, value in rows}


def test_first_build_writes_one_file_per_metric_and_year(data_dir: Path) -> None:
    land_window(
        data_dir,
        PRICE,
        "2023-12-31",
        [hourly("2023-12-31", 100), hourly("2024-01-01", 200)],
        EARLY,
    )
    land_window(data_dir, PRICE, "2024-01-02", [hourly("2024-01-02", 300)], EARLY)
    assert build_silver() == {"windows": 2, "partitions": 2, "silver_rows": 72}
    table = open_silver()
    assert table is not None
    assert table.metadata().partition_columns == ["metric", "year"]
    assert len(table.files()) == 2


def test_only_new_or_changed_windows_are_merged(data_dir: Path) -> None:
    land_window(data_dir, PRICE, "2024-01-01", [hourly("2024-01-01", 100)], EARLY)
    build_silver()
    assert build_silver()["windows"] == 0
    land_window(data_dir, PRICE, "2024-01-02", [hourly("2024-01-02", 200)], EARLY)
    assert build_silver() == {"windows": 1, "partitions": 1, "silver_rows": 48}
    # The same window downloaded again with a corrected value.
    land_window(data_dir, PRICE, "2024-01-02", [hourly("2024-01-02", 250.5)], LATE)
    assert build_silver()["windows"] == 1
    assert stored(data_dir)[("PrecBolsNaci", date(2024, 1, 2))] == (24, 250.5)


def test_the_last_download_wins_whatever_the_file_order(data_dir: Path) -> None:
    """A monthly reload is older by name, but newer in fact, than a daily window inside it."""
    land_window(data_dir, DEMAND, "2024-01-05", [hourly("2024-01-05", 2_000_000)], EARLY)
    land_window(data_dir, DEMAND, "2024-01-01", [hourly("2024-01-05", 9_000_000)], LATE)
    build_silver()
    assert stored(data_dir)[("DemaCome", date(2024, 1, 5))] == (24, 9.0)
    stale = data_dir / "lakehouse" / "bronze" / "DemaCome" / "2024-01-05.json"
    stale.write_text(stale.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    assert build_silver()["windows"] == 1
    assert stored(data_dir)[("DemaCome", date(2024, 1, 5))] == (24, 9.0)


def test_a_full_rebuild_gives_the_same_table_as_the_increments(data_dir: Path) -> None:
    land_window(data_dir, PRICE, "2023-12-31", [hourly("2023-12-31", 1)], EARLY)
    build_silver()
    land_window(
        data_dir, PRICE, "2023-12-30", [hourly("2023-12-31", 2), hourly("2024-01-01", 3)], LATE
    )
    build_silver()
    incremental = stored(data_dir)
    build_silver(full=True)
    assert stored(data_dir) == incremental


def test_a_crash_before_saving_the_state_only_repeats_work(data_dir: Path, monkeypatch) -> None:
    land_window(data_dir, PRICE, "2024-01-01", [hourly("2024-01-01", 100)], EARLY)
    build_silver()
    land_window(data_dir, PRICE, "2024-01-02", [hourly("2024-01-02", 200)], EARLY)
    with monkeypatch.context() as patch:
        patch.setattr(lakehouse, "_save_state", lambda *_: (_ for _ in ()).throw(OSError("disk")))
        try:
            build_silver()
        except OSError:
            pass
    assert build_silver() == {"windows": 1, "partitions": 1, "silver_rows": 48}


def test_events_without_download_time_never_replace_a_download(data_dir: Path) -> None:
    land_window(data_dir, PRICE, "2024-01-01", [hourly("2024-01-01", 100)], EARLY)
    build_silver()
    event = {
        "metric": "PrecBolsNaci",
        "timestamp": "2024-01-01T00:00:00-05:00",
        "date": "2024-01-01",
        "hour": 0,
        "entity_id": "Sistema",
        "value": 999.0,
        "unit": "COP/kWh",
        "price_spike": True,
    }
    upsert_silver_events(
        [event, {**event, "timestamp": "2024-01-02T00:00:00-05:00", "date": "2024-01-02"}]
    )
    assert stored(data_dir) == {
        ("PrecBolsNaci", date(2024, 1, 1)): (24, 100.0),
        ("PrecBolsNaci", date(2024, 1, 2)): (1, 999.0),
    }


def test_nothing_to_build(data_dir: Path) -> None:
    assert build_silver()["silver_rows"] == 0
