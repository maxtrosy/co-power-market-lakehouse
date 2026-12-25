"""Measured findings and figures, computed from the gold marts built by dbt."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.axes import Axes
from matplotlib.patches import Patch

from copower.analysis.forecast import evaluate_demand_forecast, forecast_next_week
from copower.analysis.stats import (
    correlation_with_interval,
    lagged_correlations,
    without_each_episode,
)
from copower.settings import settings

INK, MUTED, GRID = "#1f2933", "#5b6770", "#dfe3e6"
BLUE, WARM, COLD = "#2a78d6", "#e8a598", "#a9c8ea"


def gold_path(data_dir: Path | None = None) -> Path:
    """Return the DuckDB file dbt writes."""
    return (data_dir or settings.data_dir) / "gold.duckdb"


def run_analysis(data_dir: Path | None = None, docs_dir: Path = Path("docs")) -> dict[str, object]:
    """Compute every published figure and number, and store next week's demand forecast."""
    path = gold_path(data_dir)
    if not path.exists():
        raise FileNotFoundError(f"{path} does not exist; run `copower gold` first")
    with duckdb.connect(str(path), read_only=True) as connection:
        monthly = connection.execute("select * from agg_monthly_price_vs_enso order by month").df()
        daily = connection.execute("select * from fct_daily_market order by event_date").df()
        demand = connection.execute(
            """select timestamp, commercial_demand_gwh as value from fct_hourly_market
               where commercial_demand_gwh is not null and not is_demand_preliminary
               order by timestamp"""
        ).df()
    images = docs_dir / "img"
    images.mkdir(parents=True, exist_ok=True)
    results: dict[str, object] = {
        "start": str(daily.event_date.min().date()),
        "end": str(daily.event_date.max().date()),
        "preliminary_demand_days": [
            str(day.date()) for day in daily.loc[daily.is_demand_preliminary, "event_date"]
        ],
        "enso_and_price": _enso_and_price(monthly),
        "reservoirs_and_price": _reservoirs_and_price(daily),
        "forecast": evaluate_demand_forecast(demand),
    }
    _plot_price_and_oni(monthly, images / "monthly-price-oni.png")
    _plot_reservoirs_and_price(daily, images / "reservoir-vs-price.png")
    forecast_file = (data_dir or settings.data_dir) / "demand_forecast.parquet"
    forecast_next_week(demand).to_parquet(forecast_file, index=False)
    body = json.dumps(results, indent=2, default=str) + "\n"
    for folder in (docs_dir, data_dir or settings.data_dir):
        (folder / "analysis_results.json").write_text(body, encoding="utf-8")
    return results


def _enso_and_price(monthly: pd.DataFrame) -> dict[str, object]:
    """Follow the chain from El Niño to rivers, reservoirs and the price, month by month."""
    frame = monthly.set_index("month")
    oni = frame.oni_c
    log_price = pd.Series(np.log(frame.mean_real_spot_price_cop_kwh), index=frame.index)
    known = frame.dropna(subset=["oni_c", "mean_real_spot_price_cop_kwh"])
    by_phase = known.groupby("enso_phase").agg(
        months=("oni_c", "size"),
        mean_nominal_cop_kwh=("mean_spot_price_cop_kwh", "mean"),
        mean_real_cop_kwh=("mean_real_spot_price_cop_kwh", "mean"),
        median_real_cop_kwh=("mean_real_spot_price_cop_kwh", "median"),
        inflow_pct_of_normal=("inflow_pct_of_normal", "mean"),
        reservoir_pct=("mean_reservoir_pct", "mean"),
    )
    lags = {
        "oni_leads_price": lagged_correlations(oni, log_price, 6),
        "oni_leads_inflows": lagged_correlations(oni, frame.inflow_pct_of_normal, 6),
        "inflows_lead_price": lagged_correlations(frame.inflow_pct_of_normal, log_price, 6),
        "reservoirs_lead_price": lagged_correlations(frame.mean_reservoir_pct, log_price, 6),
    }
    return {
        "months": len(known),
        "real_prices_in_pesos_of": str(frame.real_price_pesos_of.max().date())[:7],
        "nominal_price_vs_oni": correlation_with_interval(frame.mean_spot_price_cop_kwh, oni),
        "real_price_vs_oni": correlation_with_interval(frame.mean_real_spot_price_cop_kwh, oni),
        "log_real_price_vs_oni": correlation_with_interval(log_price, oni),
        "log_real_price_vs_oni_without_each_warm_episode": without_each_episode(
            log_price, oni, frame.enso_phase
        ),
        "inflows_vs_oni": correlation_with_interval(frame.inflow_pct_of_normal, oni),
        "log_real_price_vs_inflows": correlation_with_interval(
            log_price, frame.inflow_pct_of_normal
        ),
        "log_real_price_vs_reservoir_pct": correlation_with_interval(
            log_price, frame.mean_reservoir_pct
        ),
        "correlation_by_months_of_lead": lags,
        "by_phase": by_phase.to_dict(orient="index"),
    }


def _reservoirs_and_price(daily: pd.DataFrame) -> dict[str, object]:
    """Compare the daily price with the reservoir level, in energy and in percent."""
    pairs = daily.dropna(subset=["real_spot_price_cop_kwh", "reservoir_pct"])
    bands = pd.cut(pairs.reservoir_pct, [0, 40, 50, 60, 70, 80, 100], right=False)
    summary = pairs.groupby(bands, observed=True).real_spot_price_cop_kwh.agg(["size", "median"])
    return {
        "days": len(pairs),
        "pearson_nominal_price_vs_energy": float(
            pairs.spot_price_cop_kwh.corr(pairs.reservoir_energy_gwh)
        ),
        "pearson_real_price_vs_pct": float(pairs.real_spot_price_cop_kwh.corr(pairs.reservoir_pct)),
        "spearman_real_price_vs_pct": float(
            pairs.real_spot_price_cop_kwh.corr(pairs.reservoir_pct, method="spearman")
        ),
        "median_real_price_by_reservoir_pct": {
            f"{band.left:g}-{band.right:g}": {"days": int(row["size"]), "cop_kwh": row["median"]}
            for band, row in summary.iterrows()
        },
    }


def _style(axis: Axes) -> None:
    axis.spines[["top", "right", "left"]].set_visible(False)
    axis.spines["bottom"].set_color(GRID)
    axis.tick_params(colors=MUTED, length=0, labelsize=9)
    axis.grid(axis="y", color=GRID, linewidth=0.8)
    axis.set_axisbelow(True)


def _plot_price_and_oni(monthly: pd.DataFrame, path: Path) -> None:
    """Draw price and ONI on separate panels that share the time axis."""
    frame = monthly.dropna(subset=["mean_real_spot_price_cop_kwh"]).set_index("month")
    pesos_of = frame.real_price_pesos_of.max()
    figure, (top, bottom) = plt.subplots(
        2, 1, figsize=(11, 6.4), sharex=True, height_ratios=[2.2, 1]
    )
    half_month = pd.Timedelta(days=15)
    episode = (frame.enso_phase != frame.enso_phase.shift()).cumsum()
    for _, months in frame.groupby(episode):
        colour = {"warm": WARM, "cold": COLD}.get(months.enso_phase.iloc[0])
        if colour is None:
            continue
        for axis in (top, bottom):
            axis.axvspan(
                months.index[0] - half_month,
                months.index[-1] + half_month,
                color=colour,
                alpha=0.35,
                linewidth=0,
            )
    top.plot(frame.index, frame.mean_real_spot_price_cop_kwh, color=BLUE, linewidth=2)
    top.set_ylim(bottom=0)
    top.set_title(
        f"Monthly mean spot price, COP/kWh in constant pesos of {pesos_of:%B %Y}",
        loc="left",
        fontsize=11,
        color=INK,
    )
    bottom.plot(frame.index, frame.oni_c, color=INK, linewidth=1.6)
    for threshold in (-0.5, 0.5):
        bottom.axhline(threshold, color=MUTED, linewidth=0.8, linestyle="--")
    bottom.set_title(
        "Oceanic Niño Index, °C · dashed lines: ±0.5 °C", loc="left", fontsize=11, color=INK
    )
    handles = [
        Patch(color=WARM, alpha=0.5, label="El Niño (warm)"),
        Patch(color=COLD, alpha=0.5, label="La Niña (cold)"),
    ]
    figure.legend(
        handles=handles, loc="lower right", ncols=2, frameon=False, fontsize=9, labelcolor=INK
    )
    for axis in (top, bottom):
        _style(axis)
        axis.margins(x=0.01)
    figure.text(0.012, 0.018, "Sources: XM, NOAA CPC, DANE", fontsize=8.5, color=MUTED)
    figure.tight_layout(rect=(0, 0.045, 1, 1))
    figure.savefig(path, dpi=150)
    plt.close(figure)


def _plot_reservoirs_and_price(daily: pd.DataFrame, path: Path) -> None:
    """Draw the daily price against the reservoir level with the median of each 5-point band."""
    pairs = daily.dropna(subset=["real_spot_price_cop_kwh", "reservoir_pct"])
    figure, axis = plt.subplots(figsize=(8, 5.2))
    axis.scatter(
        pairs.reservoir_pct,
        pairs.real_spot_price_cop_kwh,
        s=9,
        alpha=0.22,
        color=BLUE,
        linewidths=0,
    )
    band = (pairs.reservoir_pct // 5) * 5 + 2.5
    grouped = pairs.groupby(band).real_spot_price_cop_kwh.agg(["size", "median"])
    grouped = grouped[grouped["size"] >= 30]
    axis.plot(
        grouped.index,
        grouped["median"],
        color=INK,
        linewidth=2,
        marker="o",
        markersize=6,
        markeredgecolor="white",
        label="Median of each 5-point band",
    )
    axis.set_yscale("log")
    axis.set_yticks([100, 200, 500, 1000, 2000], ["100", "200", "500", "1,000", "2,000"])
    axis.minorticks_off()
    axis.set_xlabel("Useful reservoir volume, % of capacity", color=MUTED, fontsize=9.5)
    axis.set_title(
        "Daily mean spot price, COP/kWh in constant pesos (log scale)",
        loc="left",
        fontsize=11,
        color=INK,
    )
    axis.legend(frameon=False, fontsize=9, labelcolor=INK)
    _style(axis)
    figure.text(0.012, 0.018, "Sources: XM, DANE", fontsize=8.5, color=MUTED)
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    figure.savefig(path, dpi=150)
    plt.close(figure)
