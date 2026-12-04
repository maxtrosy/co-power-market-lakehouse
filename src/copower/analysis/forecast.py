"""Leakage-safe weekly seasonal-naive and calendar-feature demand baselines."""

from __future__ import annotations

import holidays
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_absolute_percentage_error


def _calendar_features(timestamps: pd.Series) -> pd.DataFrame:
    """Build calendar features in Colombia local time, including public holidays."""
    local = pd.to_datetime(timestamps, utc=True).dt.tz_convert("America/Bogota")
    holiday_dates = holidays.country_holidays("CO")
    return pd.DataFrame(
        {
            "hour": local.dt.hour,
            "weekday": local.dt.dayofweek,
            "day_of_year": local.dt.dayofyear,
            "week_of_year": local.dt.isocalendar().week.astype(int),
            "is_weekend": (local.dt.dayofweek >= 5).astype(int),
            "is_holiday": local.dt.date.map(lambda d: int(d in holiday_dates)),
        }
    )


def evaluate_demand_forecast(
    frame: pd.DataFrame, test_fraction: float = 0.2
) -> dict[str, float | int]:
    """Compare lag-168 demand to calendar features on a chronological holdout."""
    data = frame[["timestamp", "value"]].copy()
    data["timestamp"] = pd.to_datetime(data["timestamp"], utc=True)
    data = data.sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)
    if len(data) < 24 * 14:
        raise ValueError("at least two weeks of hourly data are required")
    split = int(len(data) * (1 - test_fraction))
    if split < 168 or split >= len(data):
        raise ValueError("invalid chronological split; need training and holdout rows")
    train, test = data.iloc[:split], data.iloc[split:].copy()
    prior_week = data.set_index("timestamp")["value"]
    lagged = prior_week.reindex(test["timestamp"] - pd.Timedelta(7, unit="D"))
    valid = lagged.notna().to_numpy()
    test = test.iloc[np.flatnonzero(valid)].copy()
    y = test["value"].to_numpy()
    naive = lagged.to_numpy()[valid]
    model = HistGradientBoostingRegressor(max_iter=100, l2_regularization=1.0, random_state=17)
    features = _calendar_features(test["timestamp"])
    train_features = _calendar_features(train["timestamp"])
    model.fit(train_features, train["value"])
    predicted = model.predict(features)
    return {
        "train_rows": len(train),
        "test_rows": len(test),
        "seasonal_naive_mae": float(mean_absolute_error(y, naive)),
        "seasonal_naive_mape": float(mean_absolute_percentage_error(y, naive)),
        "calendar_model_mae": float(mean_absolute_error(y, predicted)),
        "calendar_model_mape": float(mean_absolute_percentage_error(y, predicted)),
    }
