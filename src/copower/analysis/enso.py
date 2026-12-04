"""Fetch NOAA CPC's published ONI table and reshape overlapping seasons."""

from __future__ import annotations

import pandas as pd

ONI_URL = "https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/"
SEASONS = ["DJF", "JFM", "FMA", "MAM", "AMJ", "MJJ", "JJA", "JAS", "ASO", "SON", "OND", "NDJ"]


def fetch_oni() -> pd.DataFrame:
    """Read NOAA's v6 seasonal ONI table as year/season/index rows."""
    tables = pd.read_html(ONI_URL, match="Year DJF JFM")
    table = next((t for t in tables if str(t.columns[0]).lower().startswith("year")), None)
    if table is None:
        raise ValueError("NOAA ONI table was not found; upstream page layout may have changed")
    table.columns = [str(c).strip() for c in table.columns]
    table = table.rename(columns={table.columns[0]: "year"})
    long = table.melt(
        id_vars="year",
        value_vars=[s for s in SEASONS if s in table.columns],
        var_name="season",
        value_name="oni",
    )
    long["oni"] = pd.to_numeric(long["oni"], errors="coerce")
    long["year"] = pd.to_numeric(long["year"], errors="coerce")
    return (
        long.dropna().astype({"year": int}).sort_values(["year", "season"]).reset_index(drop=True)
    )


def warm_cold_phase(oni: float, threshold: float = 0.5) -> str:
    """Label an ONI season by its anomaly; official episodes additionally require persistence."""
    if oni >= threshold:
        return "warm"
    if oni <= -threshold:
        return "cold"
    return "neutral"


def label_persistent_episodes(
    frame: pd.DataFrame, threshold: float = 0.5, minimum_seasons: int = 5
) -> pd.DataFrame:
    """Label contiguous warm/cold runs only when they persist for the official minimum."""
    ordered = frame.sort_values("timestamp").reset_index(drop=True).copy()
    raw_phase = ordered["oni"].map(lambda value: warm_cold_phase(float(value), threshold))
    labels = ["neutral"] * len(ordered)
    start = 0
    while start < len(ordered):
        phase = raw_phase.iloc[start]
        end = start + 1
        while end < len(ordered) and raw_phase.iloc[end] == phase:
            end += 1
        if phase != "neutral" and end - start >= minimum_seasons:
            labels[start:end] = [phase] * (end - start)
        start = end
    ordered["enso_phase"] = labels
    return ordered
