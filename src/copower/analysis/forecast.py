"""Week-ahead hourly demand forecast, evaluated the way it would be used.

Every feature is at least 168 hours old, so each prediction could have been made a week before
the hour it describes. The model learns the ratio between an hour and the same hour one week
earlier, not the demand itself: trees cannot extrapolate a level they never saw, and Colombian
demand grows every year.
"""

from __future__ import annotations

from datetime import date, timedelta

import holidays
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

WEEK_HOURS = 168
LAG_WEEKS = (1, 2, 3, 4)
REFIT_DAYS = 182
TIMEZONE = "America/Bogota"


def hourly_series(frame: pd.DataFrame) -> pd.Series:
    """Return demand on a gap-free hourly index, so a shift of n rows is always n hours."""
    timestamps = pd.to_datetime(frame["timestamp"], utc=True)
    series = pd.Series(frame["value"].to_numpy(dtype=float), index=timestamps).sort_index()
    series = series[~series.index.duplicated(keep="last")]
    return series.asfreq("h").tz_convert(TIMEZONE)


def build_features(demand: pd.Series) -> pd.DataFrame:
    """Build calendar features and lags that are all known one week in advance."""
    index = pd.DatetimeIndex(demand.index)
    calendar = holidays.country_holidays("CO")
    one_day = timedelta(days=1)
    days: dict[date, tuple[bool, bool, bool]] = {
        day: (day in calendar, day - one_day in calendar, day + one_day in calendar)
        for day in set(index.date)
    }
    flags = np.array([days[day] for day in index.date], dtype=float)
    is_holiday = pd.Series(flags[:, 0], index=index)
    lags = {week: demand.shift(WEEK_HOURS * week) for week in LAG_WEEKS}
    typical = pd.concat(lags.values(), axis=1).median(axis=1)
    level = lags[1].rolling(WEEK_HOURS).mean()
    features = pd.DataFrame(
        {
            "hour": index.hour,
            "weekday": index.dayofweek,
            "day_of_year": index.dayofyear,
            "is_holiday": is_holiday,
            "after_holiday": flags[:, 1],
            "before_holiday": flags[:, 2],
            "level_trend": level / lags[4].rolling(WEEK_HOURS).mean(),
            "hour_vs_level": typical / level,
        },
        index=index,
    )
    for week in LAG_WEEKS:
        features[f"holiday_{week}w_ago"] = is_holiday.shift(WEEK_HOURS * week)
        features[f"lag_{week}w_vs_typical"] = lags[week] / typical
    return features


def _fit(
    features: pd.DataFrame, demand: pd.Series, reference: pd.Series
) -> HistGradientBoostingRegressor:
    """Fit the log ratio between demand and the same hour one week earlier."""
    usable = demand.notna() & reference.notna()
    model = HistGradientBoostingRegressor(
        loss="absolute_error",
        max_iter=150,
        learning_rate=0.08,
        l2_regularization=1.0,
        random_state=17,
    )
    model.fit(features[usable], np.log(demand[usable] / reference[usable]))
    return model


def _predict(
    model: HistGradientBoostingRegressor, features: pd.DataFrame, reference: pd.Series
) -> pd.Series:
    return pd.Series(np.exp(model.predict(features)), index=features.index) * reference


def _errors(actual: pd.Series, predicted: pd.Series) -> dict[str, float]:
    error = (actual - predicted).abs()
    return {"mae_gwh": float(error.mean()), "mape_pct": float((error / actual).mean() * 100)}


def evaluate_demand_forecast(frame: pd.DataFrame, test_fraction: float = 0.2) -> dict[str, object]:
    """Compare the model with two simple references on the last part of the history.

    The holdout is walked forward: every `REFIT_DAYS` the model is refitted with everything
    known up to that day, and it never sees an hour from the block it is about to predict.
    """
    demand = hourly_series(frame)
    known = demand.dropna()
    if len(known) < WEEK_HOURS * 5:
        raise ValueError("at least five weeks of hourly data are required")
    split = known.index[int(len(known) * (1 - test_fraction))].normalize()
    features = build_features(demand)
    last_week = demand.shift(WEEK_HOURS)
    last_month = pd.concat([demand.shift(WEEK_HOURS * w) for w in LAG_WEEKS], axis=1).mean(axis=1)
    blocks = []
    start = split
    while start <= demand.index[-1]:
        end = start + timedelta(days=REFIT_DAYS)
        train = demand.index < start
        block = (demand.index >= start) & (demand.index < end)
        model = _fit(features[train], demand[train], last_week[train])
        blocks.append(_predict(model, features[block], last_week[block]))
        start = end
    predicted = pd.concat(blocks)
    scored = pd.DataFrame(
        {
            "actual": demand,
            "same_hour_last_week": last_week,
            "mean_of_last_4_weeks": last_month,
            "model": predicted,
        }
    ).loc[split:]
    scored = scored.dropna()
    holiday = features.loc[scored.index, "is_holiday"] == 1
    names = ["same_hour_last_week", "mean_of_last_4_weeks", "model"]
    return {
        "horizon_hours": WEEK_HOURS,
        "holdout_start": str(scored.index[0]),
        "holdout_end": str(scored.index[-1]),
        "train_rows": int(known.index.searchsorted(split)),
        "test_rows": len(scored),
        "refits": len(blocks),
        "errors": {name: _errors(scored["actual"], scored[name]) for name in names},
        "errors_on_holidays": {
            name: _errors(scored.loc[holiday, "actual"], scored.loc[holiday, name])
            for name in names
        }
        if holiday.any()
        else {},
        "holiday_rows": int(holiday.sum()),
    }


def forecast_next_week(frame: pd.DataFrame) -> pd.DataFrame:
    """Fit on the whole history and predict the 168 hours after the last known one."""
    demand = hourly_series(frame)
    demand = demand.loc[: demand.last_valid_index()]
    future = pd.date_range(
        demand.index[-1] + timedelta(hours=1), periods=WEEK_HOURS, freq="h", tz=TIMEZONE
    )
    extended = pd.concat([demand, pd.Series(np.nan, index=future)])
    features = build_features(extended)
    last_week = extended.shift(WEEK_HOURS)
    known = extended.notna()
    model = _fit(features[known], extended[known], last_week[known])
    predicted = _predict(model, features.loc[future], last_week.loc[future])
    return pd.DataFrame({"timestamp": future, "forecast_gwh": predicted.to_numpy()})
