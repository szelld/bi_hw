"""Egységteszt: az elemzések számításai szintetikus adaton (ismert válasszal)."""
import numpy as np
import pandas as pd

from mercado_lens import analytics


def _calendar(weeks: pd.DatetimeIndex) -> pd.DataFrame:
    days = pd.DataFrame({"date_day": pd.date_range(weeks[0], weeks[-1] + pd.Timedelta(weeks=8))})
    days["is_holiday"] = False
    days["is_black_friday"] = False
    return analytics.weekly_calendar(days)


def _series(n: int = 60, seed: int = 1) -> pd.Series:
    rng = np.random.default_rng(seed)
    weeks = pd.date_range("2017-01-02", periods=n, freq="W-MON")
    return pd.Series(1000 + 20 * np.arange(n) + rng.normal(0, 30, n), index=weeks)


def test_forecast_too_short_history_gives_empty_tables():
    series = _series(10)
    forecast, evaluation = analytics.rolling_forecast(series, _calendar(series.index))
    assert forecast.empty and evaluation.empty
    assert list(forecast.columns) == analytics.FORECAST_COLUMNS
    assert list(evaluation.columns) == analytics.EVAL_COLUMNS


def test_forecast_backtest_and_future_shape():
    series = _series(60)
    forecast, evaluation = analytics.rolling_forecast(series, _calendar(series.index))
    backtest = forecast[forecast.kind == "visszamérés"]
    future = forecast[forecast.kind == "előrejelzés"]
    assert backtest["week_start"].nunique() == 60 - analytics.MIN_TRAIN_WEEKS
    assert future["week_start"].nunique() == analytics.HORIZON_WEEKS
    assert future["week_start"].min() > series.index.max()
    assert set(evaluation["model"]) == {"naive", "seasonal_naive", "ma4", "ridge"}
    assert (evaluation["weeks"] == 60 - analytics.MIN_TRAIN_WEEKS).all()


def test_forecast_never_uses_future_values():
    """Időrendi kiértékelés: egy hét előrejelzése nem változhat attól, ami utána történik."""
    series = _series(60)
    changed = series.copy()
    changed.iloc[45:] = changed.iloc[45:] * 5  # a 45. héttől "más jövő"
    calendar = _calendar(series.index)
    a, _ = analytics.rolling_forecast(series, calendar)
    b, _ = analytics.rolling_forecast(changed, calendar)
    cutoff = series.index[45]
    past_a = a[(a.kind == "visszamérés") & (a.week_start <= cutoff)].reset_index(drop=True)
    past_b = b[(b.kind == "visszamérés") & (b.week_start <= cutoff)].reset_index(drop=True)
    pd.testing.assert_series_equal(past_a["prediction"], past_b["prediction"])


def test_ridge_beats_naive_on_trending_series():
    series = _series(70)
    _, evaluation = analytics.rolling_forecast(series, _calendar(series.index))
    by_model = evaluation.set_index("model")
    assert by_model.loc["ridge", "mae"] < by_model.loc["ma4", "mae"]
    assert by_model.loc["naive", "skill_vs_naive_pct"] == 0


def test_delay_effect_finds_planted_effect():
    rng = np.random.default_rng(7)
    n = 4000
    late = rng.random(n) < 0.15
    delay = np.where(late, rng.integers(1, 20, n), -rng.integers(1, 15, n))
    latent = 1.5 - 0.25 * np.clip(delay, 0, None) - 1.2 * late + rng.logistic(0, 1, n)
    score = np.clip(np.digitize(latent, [-2.5, -1.2, 0.0, 1.2]) + 1, 1, 5)
    orders = pd.DataFrame({
        "review_score": score, "delay_days": delay, "avg_distance_km": rng.uniform(10, 2000, n),
        "freight_ratio": rng.uniform(0.05, 0.6, n), "n_items": rng.integers(1, 4, n),
        "region": rng.choice(["Sudeste", "Sul", "Nordeste"], n),
    })
    coefs, summary = analytics.delay_effect(orders)
    by_term = coefs.set_index("term")
    assert by_term.loc["late_days", "odds_ratio"] < 1 and by_term.loc["late_days", "p_value"] < 0.001
    assert by_term.loc["distance_100km", "p_value"] > 0.01  # a távolságnak itt nincs valódi hatása
    metrics = summary.set_index("metric")["value"]
    assert metrics["Átlagpontszám – késett"] < metrics["Átlagpontszám – időben"]
    assert metrics["Mann–Whitney p-érték"] < 0.001


def test_delay_effect_small_sample_is_empty():
    coefs, summary = analytics.delay_effect(pd.DataFrame({"review_score": [5], "delay_days": [0], "avg_distance_km": [1.0],
                                                           "freight_ratio": [0.1], "n_items": [1], "region": ["Sul"]}))
    assert coefs.empty and summary.empty and list(coefs.columns) == analytics.DELAY_COEF_COLUMNS


def test_state_potential_flags_underperformer():
    rng = np.random.default_rng(3)
    gdp = rng.uniform(15000, 80000, 12)
    population = rng.uniform(1e6, 2e7, 12)
    orders = population / 1000 * 0.00001 * gdp ** 1.0  # rendelés/fő arányos a GDP/fővel
    orders[4] *= 0.3  # egy állam a vártnál jóval kevesebbet rendel
    states = pd.DataFrame({
        "state": [f"S{i}" for i in range(12)], "iso_code": "BR-XX", "state_name": "x", "region": "r",
        "population": population, "gdp_per_capita_brl": gdp, "orders": orders.round(), "revenue_brl": orders * 100,
    })
    potential, summary = analytics.state_potential(states)
    worst = potential.sort_values("performance_pct").iloc[0]
    assert worst["state"] == "S4" and worst["rank"] == 1 and worst["potential_orders"] > 0
    capped = potential["performance_pct_capped"]
    assert capped.min() == -capped.max()  # szimmetrikus: a divergáló skála közepe 0%
    assert (capped.abs() <= potential["performance_pct"].abs() + 1e-9).all()
    assert 0.6 < summary.set_index("metric").loc["GDP-rugalmasság (meredekség)", "value"] < 1.5  # az egy kiugró állam torzítja


def test_customer_segments_profile_sums_to_all_customers():
    rng = np.random.default_rng(5)
    n = 3000
    rfm = pd.DataFrame({
        "recency_days": rng.integers(1, 600, n),
        "frequency": np.where(rng.random(n) < 0.05, 2, 1),
        "monetary": rng.lognormal(4.8, 0.7, n),
    })
    profile, silhouettes, summary = analytics.customer_segments(rfm)
    assert profile["customers"].sum() == n
    assert abs(profile["share"].sum() - 1) < 0.01
    assert silhouettes["chosen"].sum() == 1 and silhouettes["k"].min() >= 3
    repeat = summary.set_index("metric").loc["Visszatérő vevők aránya (%)", "value"]
    assert repeat == round(100 * float((rfm.frequency > 1).mean()), 2)


def test_channel_performance_detects_different_conversion():
    rng = np.random.default_rng(11)
    rows = []
    for origin, n, rate in (("good", 600, 0.30), ("bad", 600, 0.03)):
        closed = rng.random(n) < rate
        rows.append(pd.DataFrame({
            "origin": origin, "is_closed": closed, "days_to_close": np.where(closed, rng.integers(1, 60, n), np.nan),
            "has_sales": closed & (rng.random(n) < 0.5), "revenue_180d": np.where(closed, rng.gamma(2, 500, n), 0.0),
        }))
    channels, tests = analytics.channel_performance(pd.concat(rows, ignore_index=True))
    by_origin = channels.set_index("origin")
    assert by_origin.loc["good", "conversion_rate"] > by_origin.loc["bad", "conversion_rate"]
    assert by_origin.loc["good", "ci_low"] > by_origin.loc["bad", "ci_high"]  # az intervallumok nem fedik egymást
    chi = tests[tests["test"].str.startswith("Khi")].iloc[0]
    assert chi["p_value"] < 0.001
