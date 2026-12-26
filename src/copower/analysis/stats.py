"""Correlations with honest uncertainty for short, autocorrelated monthly series."""

from __future__ import annotations

import numpy as np
import pandas as pd


def correlation_with_interval(
    left: pd.Series, right: pd.Series, block: int = 12, draws: int = 5000, seed: int = 17
) -> dict[str, float | int]:
    """Return Pearson's r with a 95% moving-block bootstrap interval.

    A month looks like the month before it, so 140 months are far fewer than 140 independent
    observations. Resampling whole blocks of a year keeps that dependence; resampling single
    months would give an interval that is much too narrow.
    """
    pairs = pd.concat([left, right], axis=1).dropna().to_numpy(dtype=float)
    size = len(pairs)
    if size < 2 * block:
        raise ValueError("the series must cover at least two blocks")
    generator = np.random.default_rng(seed)
    starts = generator.integers(0, size - block + 1, size=(draws, int(np.ceil(size / block))))
    rows = (starts[:, :, None] + np.arange(block)).reshape(draws, -1)[:, :size]
    x, y = pairs[rows, 0], pairs[rows, 1]
    x = x - x.mean(axis=1, keepdims=True)
    y = y - y.mean(axis=1, keepdims=True)
    resampled = (x * y).sum(axis=1) / np.sqrt((x**2).sum(axis=1) * (y**2).sum(axis=1))
    low, high = np.percentile(resampled, [2.5, 97.5])
    return {
        "r": float(np.corrcoef(pairs[:, 0], pairs[:, 1])[0, 1]),
        "ci95_low": float(low),
        "ci95_high": float(high),
        "pairs": size,
    }


def lagged_correlations(leading: pd.Series, following: pd.Series, max_lag: int) -> dict[int, float]:
    """Correlate `following` with `leading` observed 0..max_lag months earlier."""
    return {lag: float(following.corr(leading.shift(lag))) for lag in range(max_lag + 1)}


def without_each_episode(
    left: pd.Series, right: pd.Series, phase: pd.Series, label: str = "warm"
) -> dict[str, float]:
    """Recompute the correlation leaving out one episode at a time."""
    inside = phase == label
    episode = (inside & ~inside.shift(fill_value=False)).cumsum().where(inside)
    result = {}
    for number in sorted(episode.dropna().unique()):
        months = episode.index[episode == number]
        name = f"{months[0]:%Y-%m}..{months[-1]:%Y-%m}"
        keep = episode != number
        result[name] = float(left[keep].corr(right[keep]))
    return result
