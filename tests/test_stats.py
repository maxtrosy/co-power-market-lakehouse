import numpy as np
import pandas as pd
import pytest

from copower.analysis.stats import (
    correlation_with_interval,
    lagged_correlations,
    without_each_episode,
)

MONTHS = pd.date_range("2015-01-01", periods=144, freq="MS")


def test_the_interval_is_wider_when_months_resemble_each_other() -> None:
    generator = np.random.default_rng(1)
    noise = generator.normal(size=(2, 144))
    slow = pd.DataFrame(noise.T).rolling(12, min_periods=1).mean()
    independent = correlation_with_interval(pd.Series(noise[0]), pd.Series(noise[1]))
    dependent = correlation_with_interval(slow[0], slow[1])
    assert dependent["ci95_high"] - dependent["ci95_low"] > 1.5 * (
        independent["ci95_high"] - independent["ci95_low"]
    )


def test_the_interval_contains_a_strong_correlation() -> None:
    generator = np.random.default_rng(2)
    base = pd.Series(generator.normal(size=144))
    result = correlation_with_interval(base, base + generator.normal(scale=0.3, size=144))
    assert result["ci95_low"] < result["r"] < result["ci95_high"]
    assert result["ci95_low"] > 0.8


def test_lags_measure_how_early_the_first_series_moves() -> None:
    generator = np.random.default_rng(3)
    leading = pd.Series(generator.normal(size=144), index=MONTHS)
    lags = lagged_correlations(leading, leading.shift(3), max_lag=5)
    assert max(lags, key=lambda lag: lags[lag]) == 3
    assert lags[3] == pytest.approx(1)


def test_each_warm_episode_is_left_out_once() -> None:
    phase = pd.Series("neutral", index=MONTHS)
    phase.iloc[0:12] = "warm"
    phase.iloc[100:110] = "warm"
    values = pd.Series(np.arange(144.0), index=MONTHS)
    result = without_each_episode(values, values, phase)
    assert list(result) == ["2015-01..2015-12", "2023-05..2024-02"]
