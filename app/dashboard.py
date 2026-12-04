"""Streamlit dashboard for measured Colombian market lakehouse snapshots."""

from pathlib import Path

import pandas as pd
import streamlit as st

st.set_page_config(page_title="Colombian Power Market", page_icon="⚡", layout="wide")
st.title("Colombian wholesale power market")
st.caption("Historical XM data · UTC−05:00 · Kafka replay is a simulation, not a live feed")

root = Path("/data") if Path("/data/lakehouse").exists() else Path("data")
silver_path = root / "lakehouse" / "silver_parquet" / "market_events.parquet"
if not silver_path.exists():
    st.info(
        "No silver snapshot yet. Run `make backfill` and `make transform` to populate the lakehouse."
    )
    st.stop()

events = pd.read_parquet(silver_path)
events["timestamp"] = pd.to_datetime(events["timestamp"], utc=True).dt.tz_convert("America/Bogota")
price = events.loc[events.metric == "PrecBolsNaci"].sort_values("timestamp")
demand = events.loc[events.metric == "DemaCome"].sort_values("timestamp")
generation = events.loc[events.metric == "Gene"].sort_values("timestamp")
reservoir = events.loc[events.metric == "VoluUtilDiarEner"].sort_values("timestamp")

latest_price = float(price.iloc[-1].value) if not price.empty else None
latest_demand = float(demand.iloc[-1].value) if not demand.empty else None
latest_date = (
    events.timestamp.max().strftime("%Y-%m-%d %H:%M %Z") if not events.empty else "No records"
)
metric_a, metric_b, metric_c = st.columns(3)
metric_a.metric(
    "Latest spot price", f"{latest_price:,.2f} COP/kWh" if latest_price is not None else "No data"
)
metric_b.metric(
    "Latest commercial demand",
    f"{latest_demand:,.3f} GWh" if latest_demand is not None else "No data",
)
metric_c.metric("Latest event time", latest_date)

st.subheader("Price and demand")
price_col, demand_col = st.columns(2)
if not price.empty:
    price_col.line_chart(price.set_index("timestamp")["value"], y_label="COP/kWh")
else:
    price_col.info("Spot-price series is not present in this snapshot.")
if not demand.empty:
    demand_col.line_chart(demand.set_index("timestamp")["value"], y_label="GWh")
else:
    demand_col.info("Demand series is not present in this snapshot.")

if "price_spike" in events.columns:
    spikes = events.loc[(events.metric == "PrecBolsNaci") & events.price_spike.fillna(False)]
    st.subheader("Replay spike alerts")
    if spikes.empty:
        st.caption("No price spikes have been emitted by the replay consumer yet.")
    else:
        st.dataframe(
            spikes[["timestamp", "value", "trailing_24h_mean"]].tail(20),
            use_container_width=True,
            hide_index=True,
        )
else:
    st.caption("Spike flags appear in silver after running the Kafka replay and consumer.")

st.subheader("Generation mix")
if not generation.empty and "technology" in generation.columns:
    categorized = generation.loc[generation.technology.fillna("") != ""]
    if categorized.empty:
        st.info(
            "XM resource records are present, but the live resource catalog did not classify them."
        )
    else:
        mix = categorized.groupby([pd.Grouper(key="timestamp", freq="MS"), "technology"])[
            "value"
        ].sum()
        mix = mix.unstack("technology", fill_value=0)
        share = mix.div(mix.sum(axis=1).replace(0, pd.NA), axis=0)
        st.area_chart(share, y_label="Share of generation", stack="normalize")
else:
    st.info("No resource-level generation data is present in this snapshot.")

st.subheader("Hydrology and ENSO")
hydro_col, enso_col = st.columns(2)
if not reservoir.empty and not price.empty:
    daily_price = (
        price.set_index("timestamp")["value"].resample("D").mean().rename("Spot price (COP/kWh)")
    )
    daily_volume = (
        reservoir.groupby(pd.Grouper(key="timestamp", freq="D"))["value"]
        .sum()
        .rename("Reservoir volume (GWh)")
    )
    hydro = pd.concat([daily_volume, daily_price], axis=1).dropna()
    if not hydro.empty:
        hydro_col.scatter_chart(hydro, x="Reservoir volume (GWh)", y="Spot price (COP/kWh)")
    else:
        hydro_col.info("Reservoir and spot-price dates do not overlap yet.")
else:
    hydro_col.info("Reservoir volume and spot price are needed for this comparison.")

oni_path = root / "lakehouse" / "silver" / "oni.csv"
if oni_path.exists() and not price.empty:
    oni = pd.read_csv(oni_path)
    oni["timestamp"] = pd.to_datetime(oni["timestamp"], utc=True).dt.tz_convert("America/Bogota")
    monthly_price = price.set_index("timestamp")["value"].resample("MS").mean().rename("Spot price")
    monthly_oni = oni.set_index("timestamp")["oni"].rename("ONI")
    enso = pd.concat([monthly_price, monthly_oni], axis=1).dropna()
    enso_col.line_chart(enso, y_label="Spot price (COP/kWh) · ONI (°C)")
    enso_col.caption(
        "ONI seasons overlap three months; the two plotted series have different scales."
    )
else:
    enso_col.info("Run `copower analyze` to fetch NOAA's ONI series and align it with spot price.")

st.subheader("Demand forecast baseline")
if not demand.empty and len(demand) >= 24 * 14:
    demand_series = demand.set_index("timestamp")["value"]
    last_days = demand_series.tail(24 * 21)
    forecast_frame = pd.DataFrame(
        {
            "Actual demand (GWh)": last_days,
            "Same hour last week": demand_series.shift(168).reindex(last_days.index),
        }
    )
    st.line_chart(forecast_frame, y_label="GWh")
    try:
        from copower.analysis.forecast import evaluate_demand_forecast

        scores = evaluate_demand_forecast(demand[["timestamp", "value"]])
        score_a, score_b = st.columns(2)
        score_a.metric("Seasonal-naive holdout MAE", f"{scores['seasonal_naive_mae']:.5f} GWh")
        score_b.metric("Calendar model holdout MAE", f"{scores['calendar_model_mae']:.5f} GWh")
    except ValueError as exc:
        st.info(str(exc))
else:
    st.info("At least two weeks of hourly demand are needed for the forecast baseline.")

st.subheader("Data quality and load audit")
quality_left, quality_right = st.columns(2)
quality_left.dataframe(
    events.groupby("metric").size().rename("silver rows").reset_index(),
    use_container_width=True,
    hide_index=True,
)
quality_report_path = root / "data_quality.json"
if quality_report_path.exists():
    import json

    quality_report = json.loads(quality_report_path.read_text(encoding="utf-8"))
    if quality_report.get("passed"):
        quality_right.success("Dagster silver quality checks passed.")
    else:
        quality_right.error("Dagster silver quality checks failed.")
        quality_right.write(quality_report.get("errors", quality_report.get("reason")))
else:
    quality_right.info("Run the silver data-quality asset in Dagster to publish check results.")
audit_path = root / "load_audit.jsonl"
if audit_path.exists():
    audit = pd.read_json(audit_path, lines=True)
    failures = audit.loc[audit.status == "failure"] if "status" in audit else pd.DataFrame()
    quality_left.metric("Failed loads", len(failures))
    quality_left.dataframe(audit.tail(20), use_container_width=True, hide_index=True)
else:
    quality_left.info("No XM load audit has been written yet.")
