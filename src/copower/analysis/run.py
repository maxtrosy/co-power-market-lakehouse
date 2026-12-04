"""Generate measured descriptive findings and plots from the current silver snapshot."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

from copower.analysis.enso import SEASONS, fetch_oni, label_persistent_episodes
from copower.analysis.forecast import evaluate_demand_forecast
from copower.settings import settings


def _lag_correlations(
    price: pd.Series, oni: pd.Series, max_lag: int = 6
) -> dict[str, float | None]:
    """Calculate complete-pair Pearson correlations for month offsets -6..6."""
    joined = pd.concat([price.rename("price"), oni.rename("oni")], axis=1)
    result: dict[str, float | None] = {}
    for lag in range(-max_lag, max_lag + 1):
        pairs = joined.assign(oni_shifted=joined["oni"].shift(lag)).dropna()
        key = f"oni_lag_{lag:+d}_months"
        result[key] = float(pairs["price"].corr(pairs["oni_shifted"])) if len(pairs) > 2 else None
    return result


def run_analysis(data_dir: Path | None = None) -> dict[str, object]:
    """Write NOAA-aligned exploratory plots and holdout forecast metrics from actual data."""
    root = data_dir or settings.data_dir
    path = root / "lakehouse" / "silver_parquet" / "market_events.parquet"
    frame = pd.read_parquet(path)
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True).dt.tz_convert(
        "America/Bogota"
    )
    output = Path("docs/img")
    output.mkdir(parents=True, exist_ok=True)
    results: dict[str, object] = {
        "silver_rows": len(frame),
        "start": str(frame.timestamp.min()),
        "end": str(frame.timestamp.max()),
    }
    prices = frame.loc[frame.metric == "PrecBolsNaci"].set_index("timestamp")["value"]
    demand = frame.loc[frame.metric == "DemaCome"].sort_values("timestamp")
    reservoirs = frame.loc[frame.metric == "VoluUtilDiarEner"]
    generation = frame.loc[(frame.metric == "Gene") & (frame.technology.fillna("") != "")]
    oni_data: pd.DataFrame | None = None

    if not prices.empty:
        monthly = prices.resample("MS").mean().dropna()
        oni = fetch_oni()
        oni["month"] = oni["season"].map({season: i for i, season in enumerate(SEASONS, 1)})
        oni["timestamp"] = pd.to_datetime(
            dict(year=oni.year, month=oni.month, day=1)
        ).dt.tz_localize("America/Bogota")
        oni = label_persistent_episodes(oni)
        oni_data = oni
        (root / "lakehouse" / "silver").mkdir(parents=True, exist_ok=True)
        oni.to_csv(root / "lakehouse" / "silver" / "oni.csv", index=False)
        oni_series = oni.set_index("timestamp")["oni"]
        correlations = _lag_correlations(monthly, oni_series)
        results["monthly_price_vs_oni_correlations"] = correlations
        aligned = pd.concat(
            [monthly.rename("spot_price_cop_kwh"), oni_series.rename("oni_c")], axis=1
        ).dropna()
        results["monthly_price_oni_pairs"] = len(aligned)
        phases = oni.set_index("timestamp")["enso_phase"]
        by_phase = pd.concat([monthly.rename("price"), phases], axis=1).dropna()
        results["mean_monthly_price_by_enso_phase"] = {
            phase: {"months": int(len(group)), "mean_cop_kwh": float(group["price"].mean())}
            for phase, group in by_phase.groupby("enso_phase")
        }
        if not aligned.empty:
            fig, ax = plt.subplots(figsize=(11, 5))
            ax.plot(
                aligned.index,
                aligned.spot_price_cop_kwh,
                color="tab:blue",
                label="Mean spot price (COP/kWh)",
            )
            ax.set_ylabel("COP/kWh")
            ax2 = ax.twinx()
            ax2.plot(aligned.index, aligned.oni_c, color="tab:red", label="ONI (°C)")
            ax2.axhline(0.5, color="tab:red", linestyle="--", alpha=0.4)
            ax2.axhline(-0.5, color="tab:red", linestyle="--", alpha=0.4)
            ax2.set_ylabel("ONI °C (overlapping season)")
            handles = ax.get_legend_handles_labels()[0] + ax2.get_legend_handles_labels()[0]
            ax.legend(handles=handles, loc="upper left")
            ax.set_title("Monthly mean spot price (nominal) vs NOAA ONI")
            fig.tight_layout()
            fig.savefig(output / "monthly-price-oni.png", dpi=150)
            plt.close(fig)

    if not reservoirs.empty and not prices.empty:
        daily_price = prices.resample("D").mean().rename("daily_price")
        daily_res = (
            reservoirs.assign(local_date=reservoirs.timestamp.dt.date)
            .groupby("local_date")
            .value.sum()
        )
        daily_res.index = pd.to_datetime(daily_res.index).tz_localize("America/Bogota")
        pair = pd.concat([daily_price, daily_res.rename("reservoir_energy_gwh")], axis=1).dropna()
        results["reservoir_price_correlation"] = (
            float(pair.corr().iloc[0, 1]) if len(pair) > 2 else None
        )
        results["reservoir_price_days"] = len(pair)
        if len(pair):
            fig, ax = plt.subplots(figsize=(7, 5))
            ax.scatter(pair.reservoir_energy_gwh, pair.daily_price, alpha=0.35, s=12)
            from statsmodels.nonparametric.smoothers_lowess import lowess

            if len(pair) >= 5:
                trend = lowess(
                    pair.daily_price, pair.reservoir_energy_gwh, frac=0.25, return_sorted=True
                )
                ax.plot(
                    trend[:, 0], trend[:, 1], color="tab:red", linewidth=2, label="LOWESS trend"
                )
                ax.legend()
            ax.set(
                xlabel="Daily reservoir useful energy (GWh)",
                ylabel="Daily mean spot price (COP/kWh)",
            )
            fig.tight_layout()
            fig.savefig(output / "reservoir-vs-price.png", dpi=150)
            plt.close(fig)

    if not generation.empty and "technology" in generation:
        mix = (
            generation.groupby([pd.Grouper(key="timestamp", freq="MS"), "technology"])
            .value.sum()
            .unstack(fill_value=0)
        )
        if not mix.empty:
            shares = mix.div(mix.sum(axis=1).replace(0, pd.NA), axis=0)
            shares.plot.area(figsize=(11, 5), stacked=True)
            plt.ylabel("Share of resource generation")
            plt.tight_layout()
            plt.savefig(output / "generation-mix.png", dpi=150)
            plt.close()
            results["generation_mix_categories"] = list(shares.columns)
            if oni_data is not None:
                phase = oni_data.set_index("timestamp")["enso_phase"]
                aligned_shares = shares.join(phase.rename("enso_phase"), how="inner")
                results["mean_generation_share_by_enso_phase"] = (
                    aligned_shares.groupby("enso_phase")[list(shares.columns)]
                    .mean()
                    .to_dict(orient="index")
                )

    if not demand.empty:
        results["forecast"] = evaluate_demand_forecast(demand[["timestamp", "value"]])
    (output.parent / "analysis_results.json").write_text(
        json.dumps(results, indent=2, default=str), encoding="utf-8"
    )
    return results
