"""Fetch NOAA CPC's published ONI table and reshape overlapping seasons."""

from __future__ import annotations

from io import StringIO
from pathlib import Path

import pandas as pd

from copower.settings import settings

ONI_URL = "https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/"
SEASONS = ["DJF", "JFM", "FMA", "MAM", "AMJ", "MJJ", "JJA", "JAS", "ASO", "SON", "OND", "NDJ"]


def fetch_oni(source: str | StringIO = ONI_URL) -> pd.DataFrame:
    """Read NOAA's v6 seasonal ONI table as year/season/index rows.

    The NOAA page lays the table out with plain ``<td>`` cells and repeats the
    ``Year DJF JFM ...`` header row every decade, so the header is located by content.
    """
    tables = pd.read_html(source, match="DJF", flavor="lxml")
    table = None
    for candidate in tables:
        first = candidate.iloc[:, 0].astype(str).str.strip().str.lower()
        if (first == "year").any() and candidate.shape[1] >= len(SEASONS) + 1:
            table = candidate
            break
    if table is None:
        raise ValueError("NOAA ONI table was not found; upstream page layout may have changed")
    header_rows = table.iloc[:, 0].astype(str).str.strip().str.lower() == "year"
    header = [str(c).strip() for c in table.loc[header_rows].iloc[0]]
    table = table.loc[~header_rows].copy()
    table.columns = header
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


def oni_path(data_dir: Path | None = None) -> Path:
    """Return the ONI file dbt reads."""
    return (data_dir or settings.data_dir) / "lakehouse" / "silver" / "oni.csv"


def refresh_oni(data_dir: Path | None = None, source: str | StringIO = ONI_URL) -> int:
    """Download the ONI table, label its episodes and store it for the gold models."""
    oni = fetch_oni(source)
    # Each season is dated on its middle month: DJF is January, JFM is February...
    oni["month"] = oni["season"].map({season: i for i, season in enumerate(SEASONS, 1)})
    oni["timestamp"] = pd.to_datetime(dict(year=oni.year, month=oni.month, day=1)).dt.tz_localize(
        "America/Bogota"
    )
    oni = label_persistent_episodes(oni)
    path = oni_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    oni.to_csv(path, index=False)
    return len(oni)
