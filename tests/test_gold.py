"""Run bronze -> silver -> gold on a small synthetic market and check the marts."""

from datetime import date, timedelta
from io import StringIO
from pathlib import Path

import duckdb
import pytest
from conftest import DEMAND, INFLOW, LEVEL, NORMAL_INFLOW, PRICE, daily, hourly, land_window

from copower.analysis.enso import SEASONS, refresh_oni
from copower.gold import build_gold
from copower.lakehouse import build_silver

pytest.importorskip("dbt")

DAYS = [date(2024, 1, 1) + timedelta(days=offset) for offset in range(40)]
RETRIEVED = "2024-03-01T00:00:00+00:00"


@pytest.fixture
def gold(data_dir: Path) -> duckdb.DuckDBPyConnection:
    names = [day.isoformat() for day in DAYS]
    # XM has published only a quarter of the last day's demand.
    demand = [hourly(name, 9_000_000) for name in names[:-1]] + [hourly(names[-1], 2_200_000)]
    # The price jumps on the second day.
    prices = [hourly(name, 900 if name == names[1] else 300) for name in names]
    # On the first day river B has a normal but no measured inflow.
    inflows = [
        daily(name, {"A": 50e6} if i == 0 else {"A": 50e6, "B": 5e6})
        for i, name in enumerate(names)
    ]
    for metric, items in {
        PRICE: prices,
        DEMAND: demand,
        LEVEL: [daily(name, {"Sistema": 0.67}) for name in names],
        INFLOW: inflows,
        NORMAL_INFLOW: [daily(name, {"A": 100e6, "B": 10e6}) for name in names],
    }.items():
        land_window(data_dir, metric, names[0], items, RETRIEVED)
    build_silver()
    (data_dir / "lakehouse" / "silver" / "oni.csv").write_text(
        "year,season,oni,month,timestamp,enso_phase\n"
        "2024,DJF,1.8,1,2024-01-01,warm\n2024,JFM,1.5,2,2024-02-01,warm\n",
        encoding="utf-8",
    )
    build_gold()
    return duckdb.connect(str(data_dir / "gold.duckdb"), read_only=True)


def test_marts_keep_units_flags_and_comparisons_right(gold: duckdb.DuckDBPyConnection) -> None:
    first, last = DAYS[0], DAYS[-1]
    # Energy in GWh, percentages in percent.
    assert gold.execute(
        "select distinct commercial_demand_gwh from fct_hourly_market where event_date = ?", [first]
    ).fetchall() == [(9.0,)]
    assert gold.execute("select distinct reservoir_pct from fct_daily_hydrology").fetchall() == [
        (67.0,)
    ]
    # The half-published day is flagged and left out of the profile.
    assert gold.execute(
        "select event_date from fct_daily_market where is_demand_preliminary"
    ).fetchall() == [(last,)]
    assert gold.execute("select distinct mean_demand_gwh from agg_demand_profile").fetchall() == [
        (9.0,)
    ]
    # A river without a report is not counted as a dry river.
    assert gold.execute(
        "select distinct inflow_pct_of_normal from fct_daily_hydrology"
    ).fetchall() == [(50.0,)]
    # Only the first hour of the jump beats the previous 24 hours by two deviations.
    spikes = gold.execute(
        "select min(event_date), max(event_date) from fct_hourly_market where is_price_spike"
    ).fetchone()
    assert spikes == (DAYS[1], DAYS[1])
    # Constant pesos: January 2024 (138.98) expressed in pesos of the last month of the seed.
    nominal, real, latest = gold.execute(
        """select mean_spot_price_cop_kwh, mean_real_spot_price_cop_kwh,
                  (select max_by(cpi_index, month) from cpi_monthly)
           from agg_monthly_price_vs_enso where month = '2024-01-01'"""
    ).fetchone() or (0, 0, 0)
    assert real == pytest.approx(nominal * latest / 138.98)


def test_the_dashboard_opens_on_these_marts(gold: duckdb.DuckDBPyConnection) -> None:
    from streamlit.testing.v1 import AppTest

    gold.close()
    app = AppTest.from_file(str(Path("app/dashboard.py").resolve()), default_timeout=60).run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == [
        "300 COP/kWh",
        "216 GWh",
        "67% full",
        "50% of normal",
    ]
    assert "09 Feb 2024" in app.warning[0].value


def test_oni_is_dated_on_the_middle_month(data_dir: Path) -> None:
    pytest.importorskip("lxml")
    header = "<tr><td>Year</td>" + "".join(f"<td>{s}</td>" for s in SEASONS) + "</tr>"
    row = "<tr><td>2015</td>" + "".join("<td>0.9</td>" for _ in SEASONS) + "</tr>"
    assert refresh_oni(data_dir, StringIO(f"<table>{header}{row}</table>")) == 12
    text = (data_dir / "lakehouse" / "silver" / "oni.csv").read_text(encoding="utf-8")
    assert "2015,DJF,0.9,1,2015-01-01 00:00:00-05:00,warm" in text
