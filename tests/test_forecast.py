import numpy as np
import pandas as pd
import pytest

from copower.analysis.forecast import (
    build_features,
    evaluate_demand_forecast,
    forecast_next_week,
    hourly_series,
)


def growing_demand(days: int) -> pd.DataFrame:
    """Demand with a daily shape, quieter Sundays and steady growth."""
    timestamps = pd.date_range("2024-01-08", periods=24 * days, freq="h", tz="America/Bogota")
    shape = 8 + np.sin(timestamps.hour / 24 * 2 * np.pi) - (timestamps.dayofweek == 6) * 1.0
    growth = 1 + np.arange(len(timestamps)) / len(timestamps) * 0.3
    return pd.DataFrame({"timestamp": timestamps, "value": shape * growth})


def test_no_feature_uses_the_last_week() -> None:
    """Changing anything less than 168 hours old must not change the features of an hour."""
    demand = hourly_series(growing_demand(60))
    target = demand.index[-1]
    altered = demand.copy()
    altered.iloc[-168:] = 1000.0
    pd.testing.assert_series_equal(
        build_features(demand).loc[target], build_features(altered).loc[target]
    )


def test_holdout_is_chronological_and_the_model_follows_growth() -> None:
    result = evaluate_demand_forecast(growing_demand(200))
    assert result["train_rows"] + result["test_rows"] == 200 * 24
    assert (
        result["errors"]["model"]["mape_pct"] < result["errors"]["same_hour_last_week"]["mape_pct"]
    )


def test_a_gap_does_not_shift_the_lags() -> None:
    frame = growing_demand(60)
    whole = build_features(hourly_series(frame))
    broken = build_features(hourly_series(frame.drop(index=range(100, 124))))
    pd.testing.assert_series_equal(whole.iloc[-1], broken.iloc[-1])


def test_next_week_starts_after_the_last_known_hour() -> None:
    frame = growing_demand(60)
    forecast = forecast_next_week(frame)
    assert len(forecast) == 168
    assert forecast.timestamp.iloc[0] == frame.timestamp.iloc[-1] + pd.Timedelta(hours=1)
    assert forecast.forecast_gwh.between(5, 15).all()


def test_too_little_history_is_rejected() -> None:
    with pytest.raises(ValueError, match="five weeks"):
        evaluate_demand_forecast(growing_demand(20))
