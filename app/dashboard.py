"""Streamlit dashboard over the gold marts and the published analysis."""

import json
from pathlib import Path
from typing import Any

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

from copower.settings import settings

# Both colours stay readable on Streamlit's light and dark themes.
BLUE, GRAY = "#2a78d6", "#8a9199"
ROOT = Path(settings.data_dir)
GOLD = ROOT / "gold.duckdb"


@st.cache_data(show_spinner="Reading the gold marts…")
def query(sql: str, version: float) -> pd.DataFrame:
    """Run one read-only query; `version` changes with the file, which refreshes the cache."""
    with duckdb.connect(str(GOLD), read_only=True) as connection:
        return connection.execute(sql).df()


def read_json(name: str) -> dict[str, Any] | None:
    path = ROOT / name
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def line(frame: pd.DataFrame, x: str, y: str, title: str, colour: str = BLUE) -> alt.Chart:
    """Draw one series with a hover tooltip."""
    return (
        alt.Chart(frame)
        .mark_line(color=colour, strokeWidth=1.6)
        .encode(
            x=alt.X(f"{x}:T", title=None),
            y=alt.Y(f"{y}:Q", title=title),
            tooltip=[alt.Tooltip(f"{x}:T", title="Date"), alt.Tooltip(f"{y}:Q", format=",.1f")],
        )
        .properties(height=240)
    )


st.set_page_config(page_title="Colombian power market", page_icon="⚡", layout="wide")
st.title("Colombian wholesale power market")
st.caption("Historical data from XM, NOAA and DANE. It is not a live feed.")

if not GOLD.exists():
    st.info("There are no gold marts yet. Run `make pipeline` to build them.")
    st.stop()

VERSION = GOLD.stat().st_mtime
daily = query("select * from fct_daily_market order by event_date", VERSION)
monthly = query("select * from agg_monthly_price_vs_enso order by month", VERSION)

last = daily.iloc[-1]
complete = daily.loc[~daily.is_demand_preliminary & daily.commercial_demand_gwh.notna()]
columns = st.columns(4)
columns[0].metric("Mean spot price, last day", f"{last.spot_price_cop_kwh:,.0f} COP/kWh")
if not complete.empty:
    columns[1].metric(
        "Demand, last complete day", f"{complete.iloc[-1].commercial_demand_gwh:,.0f} GWh"
    )
columns[2].metric("Reservoirs", f"{last.reservoir_pct:.0f}% full")
columns[3].metric("River inflows", f"{last.inflow_pct_of_normal:.0f}% of normal")
st.caption(f"Data up to {last.event_date:%d %B %Y}.")

preliminary = daily.loc[daily.is_demand_preliminary, "event_date"]
if not preliminary.empty:
    days = ", ".join(f"{day:%d %b %Y}" for day in preliminary)
    st.warning(f"XM has only published part of the demand of {days}. It is left out below.")

st.subheader("Spot price")
real = st.toggle("Constant pesos (adjusted for inflation)", value=True)
price_column = "real_spot_price_cop_kwh" if real else "spot_price_cop_kwh"
if real and daily.real_price_pesos_of.notna().any():
    st.caption(f"Pesos of {daily.real_price_pesos_of.max():%B %Y}, using DANE's CPI.")
st.altair_chart(line(daily, "event_date", price_column, "COP/kWh"), width="stretch")

st.subheader("El Niño, rivers and price")
st.caption(
    "Monthly averages. El Niño months come with drier rivers, and dry rivers with higher prices."
)
st.altair_chart(line(monthly, "month", "oni_c", "El Niño index (°C)", GRAY), width="stretch")
st.altair_chart(
    line(monthly, "month", "inflow_pct_of_normal", "Inflows (% of normal)"), width="stretch"
)
st.altair_chart(
    line(monthly, "month", "mean_real_spot_price_cop_kwh", "Real price (COP/kWh)"), width="stretch"
)

st.subheader("Demand next week")
analysis = read_json("analysis_results.json")
forecast_path = ROOT / "demand_forecast.parquet"
if forecast_path.exists():
    recent = query(
        """select timestamp, commercial_demand_gwh as gwh, 'Measured' as series
           from fct_hourly_market
           where not is_demand_preliminary and commercial_demand_gwh is not null
           order by timestamp desc limit 504""",
        VERSION,
    )
    forecast = pd.read_parquet(forecast_path).rename(columns={"forecast_gwh": "gwh"})
    both = pd.concat([recent, forecast.assign(series="Forecast")])
    both["timestamp"] = pd.to_datetime(both["timestamp"], utc=True)
    chart = (
        alt.Chart(both)
        .mark_line(strokeWidth=1.6)
        .encode(
            x=alt.X("timestamp:T", title=None),
            y=alt.Y("gwh:Q", title="GWh per hour", scale=alt.Scale(zero=False)),
            color=alt.Color(
                "series:N",
                title=None,
                scale=alt.Scale(domain=["Measured", "Forecast"], range=[GRAY, BLUE]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=["timestamp:T", alt.Tooltip("gwh:Q", format=".2f"), "series:N"],
        )
        .properties(height=280)
    )
    st.altair_chart(chart, width="stretch")
else:
    st.info("Run `copower analyze` to publish next week's forecast.")
if analysis:
    scores = analysis["forecast"]
    st.caption(
        f"Mean error one week ahead, measured on {scores['test_rows']:,} hours the model had "
        "not seen."
    )
    labels = {
        "same_hour_last_week": "Same hour last week",
        "mean_of_last_4_weeks": "Mean of the last 4 weeks",
        "model": "Model",
    }
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "Method": label,
                    "All hours": f"{scores['errors'][name]['mape_pct']:.1f}%",
                    "Public holidays": f"{scores['errors_on_holidays'][name]['mape_pct']:.1f}%",
                }
                for name, label in labels.items()
            ]
        ),
        hide_index=True,
        width="stretch",
    )

st.subheader("Data quality")
report = read_json("data_quality.json")
if report is None:
    st.info("Run `copower check` to publish the data-quality report.")
else:
    if report["passed"]:
        st.success("All silver checks passed.")
    for error in report["errors"]:
        st.error(error)
    for warning in report["warnings"]:
        st.warning(warning)
audit_path = ROOT / "load_audit.jsonl"
if audit_path.exists():
    audit = pd.read_json(audit_path, lines=True)
    st.caption(f"Failed loads: {(audit.status == 'failure').sum()}. Latest loads:")
    st.dataframe(
        audit[["metric", "start", "end", "rows", "status"]].tail(10),
        hide_index=True,
        width="stretch",
    )
