"""Az elemzések tiszta (adatbázistól független) számításai – így egységtesztelhetők.

Minden függvény DataFrame-et kap és DataFrame-eket ad vissza; kevés adatnál üres, de helyes
oszlopszerkezetű táblát adnak (a visszajátszás elején még alig van adat).
"""
from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd
from scipy import stats

# ---------------------------------------------------------------- naptár


def black_friday(year: int) -> date:
    """A november negyedik csütörtökét (Thanksgiving) követő péntek."""
    first = date(year, 11, 1)
    first_thursday = first + timedelta(days=(3 - first.weekday()) % 7)
    return first_thursday + timedelta(weeks=3, days=1)


# ---------------------------------------------------------------- 1. késés és távolság hatása

DELAY_COEF_COLUMNS = ["term", "label", "coef", "odds_ratio", "ci_low", "ci_high", "p_value"]
SUMMARY_COLUMNS = ["metric", "value", "note"]

TERM_LABELS = {
    "late_days": "Késés (naponként, max. 30)",
    "is_late": "Késett-e (igen/nem)",
    "distance_100km": "Távolság (100 km-enként)",
    "freight_ratio": "Szállítási díj / ár",
    "n_items": "Tételek száma",
}


def delay_effect(orders: pd.DataFrame, max_rows: int = 40000, seed: int = 42) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Mann–Whitney-próba (késett vs. időben) és ordinális logisztikus regresszió a pontszámra.

    `orders` oszlopai: review_score, delay_days, avg_distance_km, freight_ratio, n_items, region.
    """
    df = orders.dropna(subset=["review_score", "delay_days", "avg_distance_km", "freight_ratio"]).copy()
    empty = (pd.DataFrame(columns=DELAY_COEF_COLUMNS), pd.DataFrame(columns=SUMMARY_COLUMNS))
    if len(df) < 500:
        return empty
    df["review_score"] = df["review_score"].astype(int)
    df["is_late"] = (df["delay_days"] > 0).astype(int)
    df["late_days"] = df["delay_days"].clip(lower=0, upper=30).astype(float)
    df["distance_100km"] = df["avg_distance_km"].astype(float) / 100.0
    df["freight_ratio"] = df["freight_ratio"].astype(float).clip(upper=5)
    df["n_items"] = df["n_items"].astype(float)

    late = df.loc[df.is_late == 1, "review_score"]
    on_time = df.loc[df.is_late == 0, "review_score"]
    if len(late) < 30 or len(on_time) < 30 or df["review_score"].nunique() < 3:
        return empty

    u_stat, p_mw = stats.mannwhitneyu(late, on_time, alternative="two-sided")
    rank_biserial = 1 - 2 * u_stat / (len(late) * len(on_time))  # >0: a késetteké az alacsonyabb pontszám
    rho, p_rho = stats.spearmanr(df["avg_distance_km"], df["review_score"])

    summary = [
        ("Elemzett rendelések", len(df), "kiszállított, értékelt rendelések"),
        ("Késett rendelések aránya (%)", round(100 * df.is_late.mean(), 2), ""),
        ("Átlagpontszám – időben", round(on_time.mean(), 3), ""),
        ("Átlagpontszám – késett", round(late.mean(), 3), ""),
        ("Mann–Whitney p-érték", float(p_mw), "késett vs. időben érkezett rendelések pontszáma"),
        ("Hatásméret (rang-biszeriális r)", round(float(rank_biserial), 3), "0 = nincs hatás, 1 = teljes elkülönülés"),
        ("Spearman ρ (távolság ~ pontszám)", round(float(rho), 4), f"p = {p_rho:.3g}"),
    ]

    from statsmodels.miscmodels.ordinal_model import OrderedModel

    sample = df.sample(n=min(len(df), max_rows), random_state=seed)
    features = sample[["late_days", "is_late", "distance_100km", "freight_ratio", "n_items"]].copy()
    regions = pd.get_dummies(sample["region"].fillna("ismeretlen"), prefix="region", dtype=float)
    reference = "region_Sudeste" if "region_Sudeste" in regions else regions.columns[0]
    features = pd.concat([features, regions.drop(columns=[reference])], axis=1)
    features = features.loc[:, features.std() > 0]

    model = OrderedModel(sample["review_score"], features, distr="logit")
    fit = model.fit(method="bfgs", maxiter=300, disp=False)
    conf = fit.conf_int()
    coefs = []
    for term in features.columns:
        label = TERM_LABELS.get(term, term.replace("region_", "Régió: ") + f" (vs. {reference.replace('region_', '')})")
        coefs.append(
            {
                "term": term,
                "label": label,
                "coef": float(fit.params[term]),
                "odds_ratio": float(np.exp(fit.params[term])),
                "ci_low": float(np.exp(conf.loc[term, 0])),
                "ci_high": float(np.exp(conf.loc[term, 1])),
                "p_value": float(fit.pvalues[term]),
            }
        )
    summary.append(("Regresszió mintamérete", len(sample), "ordinális logit (statsmodels OrderedModel)"))
    summary.append(("McFadden pszeudo-R²", round(float(fit.prsquared), 4), ""))
    return (
        pd.DataFrame(coefs, columns=DELAY_COEF_COLUMNS),
        pd.DataFrame(summary, columns=SUMMARY_COLUMNS).astype({"value": float}),
    )


# ---------------------------------------------------------------- 2. piaci potenciál

POTENTIAL_COLUMNS = [
    "state", "iso_code", "state_name", "region", "population", "gdp_per_capita_brl", "orders", "revenue_brl",
    "orders_per_1000", "expected_orders_per_1000", "residual_log", "performance_pct", "performance_pct_capped",
    "potential_orders", "rank",
]


def state_potential(states: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Log-log regresszió: rendelés/1000 fő ~ egy főre jutó GDP. Negatív maradék = a gazdasági
    fejlettségéhez képest keveset rendelő állam (kiaknázatlan piac).

    `states`: államonként egy sor (population, gdp_per_capita_brl, orders, revenue_brl, ...).
    """
    df = states.copy()
    df["orders_per_1000"] = df["orders"] * 1000.0 / df["population"]
    fit_rows = df[(df["orders"] > 0) & (df["gdp_per_capita_brl"] > 0)]
    if len(fit_rows) < 8:
        return pd.DataFrame(columns=POTENTIAL_COLUMNS), pd.DataFrame(columns=SUMMARY_COLUMNS)

    x = np.log(fit_rows["gdp_per_capita_brl"].astype(float))
    y = np.log(fit_rows["orders_per_1000"].astype(float))
    result = stats.linregress(x, y)

    df["expected_orders_per_1000"] = np.exp(result.intercept + result.slope * np.log(df["gdp_per_capita_brl"].astype(float)))
    df["residual_log"] = np.where(df["orders"] > 0, np.log(df["orders_per_1000"].where(df["orders"] > 0, np.nan)) - np.log(df["expected_orders_per_1000"]), np.nan)
    df["performance_pct"] = 100.0 * (df["orders_per_1000"] / df["expected_orders_per_1000"] - 1)
    gap = (df["expected_orders_per_1000"] - df["orders_per_1000"]) * df["population"] / 1000.0
    df["potential_orders"] = gap.clip(lower=0).round(0)
    df["rank"] = df["performance_pct"].rank(method="first").astype(int)  # 1 = a leginkább alulteljesítő
    # Térképhez: szimmetrikusan levágott érték, hogy a divergáló színskála semleges közepe pontosan
    # 0%-ra essen (a térkép a min–max tartományra feszíti ki a skálát).
    bound = min(abs(df["performance_pct"].min()), abs(df["performance_pct"].max()))
    df["performance_pct_capped"] = df["performance_pct"].clip(lower=-bound, upper=bound)
    df = df.sort_values("rank")

    summary = pd.DataFrame(
        [
            ("Államok száma", len(fit_rows), ""),
            ("GDP-rugalmasság (meredekség)", round(float(result.slope), 3), "1% GDP/fő többlet ennyi % rendelés/fő többlettel jár"),
            ("R²", round(float(result.rvalue**2), 3), ""),
            ("Meredekség p-értéke", float(result.pvalue), ""),
        ],
        columns=SUMMARY_COLUMNS,
    )
    return df[POTENTIAL_COLUMNS], summary


# ---------------------------------------------------------------- 3. vásárlói szegmensek

SEGMENT_COLUMNS = [
    "cluster", "label", "customers", "share", "avg_recency_days", "avg_frequency", "avg_monetary", "repeat_share",
]


def customer_segments(rfm: pd.DataFrame, seed: int = 42) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """KMeans az RFM-jellemzőkön (szabványosítva); k a sziluett-érték alapján (3..6).

    A k = 2 kizárva: az csak a (ritka) visszatérőket választaná le, ami üzletileg az RFM-ből
    amúgy is látszik; legalább három szegmenst keresünk.

    Visszaad: klaszterprofilok, sziluett k-nként, összefoglaló mutatók.
    """
    from sklearn.cluster import KMeans
    from sklearn.metrics import silhouette_score
    from sklearn.preprocessing import StandardScaler

    silhouette_columns = ["k", "silhouette", "chosen"]
    if len(rfm) < 200:
        return (
            pd.DataFrame(columns=SEGMENT_COLUMNS),
            pd.DataFrame(columns=silhouette_columns),
            pd.DataFrame(columns=SUMMARY_COLUMNS),
        )
    df = rfm[["recency_days", "frequency", "monetary"]].astype(float).copy()
    features = np.column_stack([df["recency_days"], np.log1p(df["frequency"]), np.log1p(df["monetary"])])
    scaled = StandardScaler().fit_transform(features)

    rng = np.random.default_rng(seed)
    sample_idx = rng.choice(len(scaled), size=min(len(scaled), 8000), replace=False)
    scores = {}
    for k in range(3, 7):
        labels = KMeans(n_clusters=k, n_init=5, random_state=seed).fit_predict(scaled)
        if len(set(labels[sample_idx])) < 2:
            continue
        scores[k] = float(silhouette_score(scaled[sample_idx], labels[sample_idx]))
    best_k = max(scores, key=scores.get)
    labels = KMeans(n_clusters=best_k, n_init=10, random_state=seed).fit_predict(scaled)

    df["cluster"] = labels
    profile = (
        df.groupby("cluster")
        .agg(
            customers=("recency_days", "size"),
            avg_recency_days=("recency_days", "mean"),
            avg_frequency=("frequency", "mean"),
            avg_monetary=("monetary", "mean"),
            repeat_share=("frequency", lambda s: float((s > 1).mean())),
        )
        .reset_index()
    )
    profile["share"] = profile["customers"] / profile["customers"].sum()
    recency_mid, monetary_mid = df["recency_days"].median(), df["monetary"].median()

    def label(row) -> str:
        kind = "Visszatérő" if row.avg_frequency >= 1.5 else "Egyszeri"
        fresh = "friss" if row.avg_recency_days <= recency_mid else "régi"
        value = "nagy kosár" if row.avg_monetary > monetary_mid * 1.5 else "kis kosár"
        return f"{kind}, {fresh}, {value}"

    profile["label"] = profile.apply(label, axis=1)
    profile = profile.sort_values("customers", ascending=False).round(
        {"avg_recency_days": 1, "avg_frequency": 3, "avg_monetary": 2, "repeat_share": 4, "share": 4}
    )

    silhouettes = pd.DataFrame(
        [{"k": k, "silhouette": round(v, 4), "chosen": k == best_k} for k, v in scores.items()],
        columns=silhouette_columns,
    )
    summary = pd.DataFrame(
        [
            ("Vevők száma", len(rfm), "customer_unique_id szinten"),
            ("Visszatérő vevők aránya (%)", round(100 * float((rfm["frequency"] > 1).mean()), 2), "több mint egy rendelés"),
            ("Választott klaszterszám (k)", best_k, "a legnagyobb sziluett-érték alapján"),
            ("Sziluett-érték", round(scores[best_k], 3), ""),
            ("Átlagos költés (BRL)", round(float(rfm["monetary"].astype(float).mean()), 2), ""),
        ],
        columns=SUMMARY_COLUMNS,
    )
    return profile[SEGMENT_COLUMNS], silhouettes, summary


# ---------------------------------------------------------------- 4. heti bevétel-előrejelzés

FORECAST_COLUMNS = ["week_start", "model", "kind", "prediction", "actual"]
EVAL_COLUMNS = ["model", "model_label", "weeks", "mae", "bias", "mape_pct", "skill_vs_naive_pct"]
MODEL_LABELS = {
    "naive": "Alapmodell: előző hét",
    "seasonal_naive": "Alapmodell: szezonális naiv (52 hét)",
    "ma4": "Alapmodell: 4 hetes mozgóátlag",
    "ridge": "Ridge-regresszió (késleltetések + naptár)",
}
MIN_TRAIN_WEEKS = 26
HORIZON_WEEKS = 4


def weekly_calendar(days: pd.DataFrame) -> pd.DataFrame:
    """Napi naptár (date_day, is_holiday, is_black_friday) -> heti jellemzők."""
    df = days.copy()
    df["date_day"] = pd.to_datetime(df["date_day"])
    df["week_start"] = df["date_day"] - pd.to_timedelta(df["date_day"].dt.day_of_week, unit="D")
    weekly = df.groupby("week_start").agg(
        n_holidays=("is_holiday", "sum"), is_black_friday_week=("is_black_friday", "max")
    )
    weekly["n_holidays"] = weekly["n_holidays"].astype(float)
    weekly["is_black_friday_week"] = weekly["is_black_friday_week"].astype(float)
    week_of_year = weekly.index.isocalendar().week.astype(float)
    weekly["woy_sin"] = np.sin(2 * np.pi * week_of_year / 52.0).to_numpy()
    weekly["woy_cos"] = np.cos(2 * np.pi * week_of_year / 52.0).to_numpy()
    weekly["is_christmas_week"] = ((weekly.index.month == 12) & (weekly.index.day >= 18)).astype(float)
    return weekly


def _features(history: pd.Series, calendar_row: pd.Series) -> list[float]:
    """Egy célhét jellemzői kizárólag a megelőző hetekből (history) és a naptárból."""
    lags = [float(history.iloc[-i]) for i in (1, 2, 3, 4)]
    return lags + [
        float(np.mean(lags)),
        calendar_row["n_holidays"],
        calendar_row["is_black_friday_week"],
        calendar_row["is_christmas_week"],
        calendar_row["woy_sin"],
        calendar_row["woy_cos"],
    ]


def _baselines(history: pd.Series) -> dict[str, float]:
    return {
        "naive": float(history.iloc[-1]),
        "seasonal_naive": float(history.iloc[-52]) if len(history) >= 52 else float(history.iloc[-1]),
        "ma4": float(history.iloc[-4:].mean()),
    }


def _fit_ridge(train: pd.Series, calendar: pd.DataFrame):
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    rows, targets = [], []
    for i in range(4, len(train)):
        rows.append(_features(train.iloc[:i], calendar.loc[train.index[i]]))
        targets.append(float(train.iloc[i]))
    model = make_pipeline(StandardScaler(), Ridge(alpha=1.0))
    model.fit(np.array(rows), np.array(targets))
    return model


def rolling_forecast(weekly_revenue: pd.Series, calendar: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Gördülő (időrendi) kiértékelés: minden hétre csak a megelőző hetekből tanul a modell.

    `weekly_revenue`: teljes hetek bevétele, hétfői week_start indexszel, időrendben.
    `calendar`: weekly_calendar() kimenete (a jövőbeli hetekre is).
    Visszaad: (előrejelzések – visszamérés és jövő –, kiértékelés modellenként).
    """
    series = weekly_revenue.astype(float).sort_index()
    if len(series) < MIN_TRAIN_WEEKS + 4:
        return pd.DataFrame(columns=FORECAST_COLUMNS), pd.DataFrame(columns=EVAL_COLUMNS)

    records = []
    for t in range(MIN_TRAIN_WEEKS, len(series)):
        history, week = series.iloc[:t], series.index[t]  # a t. hét és az utána következők nem láthatók
        predictions = _baselines(history)
        model = _fit_ridge(history, calendar)
        predictions["ridge"] = max(0.0, float(model.predict([_features(history, calendar.loc[week])])[0]))
        for name, value in predictions.items():
            records.append({"week_start": week, "model": name, "kind": "visszamérés", "prediction": value, "actual": float(series.iloc[t])})

    # jövő: a teljes múlton tanított modell, rekurzívan a saját előrejelzéseire építve
    future_history = {name: series.copy() for name in MODEL_LABELS}
    model = _fit_ridge(series, calendar)
    for step in range(1, HORIZON_WEEKS + 1):
        week = series.index[-1] + pd.Timedelta(weeks=step)
        if week not in calendar.index:
            break
        for name in MODEL_LABELS:
            history = future_history[name]
            if name == "ridge":
                value = max(0.0, float(model.predict([_features(history, calendar.loc[week])])[0]))
            else:
                value = _baselines(history)[name]
            future_history[name] = pd.concat([history, pd.Series([value], index=[week])])
            records.append({"week_start": week, "model": name, "kind": "előrejelzés", "prediction": value, "actual": np.nan})

    forecast = pd.DataFrame(records, columns=FORECAST_COLUMNS)
    backtest = forecast[forecast.kind == "visszamérés"].copy()
    backtest["error"] = backtest["prediction"] - backtest["actual"]
    evaluation = (
        backtest.groupby("model")
        .agg(
            weeks=("error", "size"),
            mae=("error", lambda e: float(e.abs().mean())),
            bias=("error", "mean"),
            mape_pct=("error", lambda e: float((e.abs() / backtest.loc[e.index, "actual"].clip(lower=1)).mean() * 100)),
        )
        .reset_index()
    )
    naive_mae = float(evaluation.loc[evaluation.model == "naive", "mae"].iloc[0])
    evaluation["skill_vs_naive_pct"] = (1 - evaluation["mae"] / naive_mae) * 100
    evaluation["model_label"] = evaluation["model"].map(MODEL_LABELS)
    forecast["model"] = forecast["model"].map(MODEL_LABELS)
    return forecast, evaluation.round({"mae": 2, "bias": 2, "mape_pct": 2, "skill_vs_naive_pct": 2})[EVAL_COLUMNS]


# ---------------------------------------------------------------- 5. marketingcsatornák

CHANNEL_COLUMNS = [
    "origin", "leads", "closed_deals", "conversion_rate", "ci_low", "ci_high", "median_days_to_close",
    "sellers_with_sales", "revenue_180d_brl", "revenue_180d_per_deal_brl", "revenue_180d_per_lead_brl",
]
TEST_COLUMNS = ["test", "statistic", "p_value", "dof", "n", "note"]


def wilson_interval(successes: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """Wilson-féle konfidenciaintervallum egy arányra (kis mintán is jól viselkedik)."""
    if n == 0:
        return 0.0, 0.0
    p = successes / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return max(0.0, centre - half), min(1.0, centre + half)


def channel_performance(leads: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Konverzió forrásonként (khi-négyzet próba) és az eladók 180 napos bevétele (Kruskal–Wallis).

    `leads` oszlopai: origin, is_closed, days_to_close, has_sales, revenue_180d.
    """
    if len(leads) < 50:
        return pd.DataFrame(columns=CHANNEL_COLUMNS), pd.DataFrame(columns=TEST_COLUMNS)
    df = leads.copy()
    df["is_closed"] = df["is_closed"].astype(bool)
    df["revenue_180d"] = df["revenue_180d"].astype(float)
    rows = []
    for origin, group in df.groupby("origin"):
        closed = group[group.is_closed]
        low, high = wilson_interval(len(closed), len(group))
        rows.append(
            {
                "origin": origin,
                "leads": len(group),
                "closed_deals": len(closed),
                "conversion_rate": round(len(closed) / len(group), 4),
                "ci_low": round(low, 4),
                "ci_high": round(high, 4),
                "median_days_to_close": float(closed["days_to_close"].median()) if len(closed) else np.nan,
                "sellers_with_sales": int(closed["has_sales"].sum()),
                "revenue_180d_brl": round(float(closed["revenue_180d"].sum()), 2),
                "revenue_180d_per_deal_brl": round(float(closed["revenue_180d"].mean()), 2) if len(closed) else np.nan,
                "revenue_180d_per_lead_brl": round(float(closed["revenue_180d"].sum()) / len(group), 2),
            }
        )
    channels = pd.DataFrame(rows, columns=CHANNEL_COLUMNS).sort_values("revenue_180d_brl", ascending=False)

    tests = []
    table = pd.crosstab(df["origin"], df["is_closed"])
    if table.shape == (table.shape[0], 2) and table.shape[0] >= 2 and (table.values.sum(axis=0) > 0).all():
        chi2, p, dof, _ = stats.chi2_contingency(table.values)
        tests.append(("Khi-négyzet: konverzió ~ forrás", float(chi2), float(p), int(dof), int(table.values.sum()), "a konverziós arány függ-e a marketingforrástól"))
    groups = [g["revenue_180d"].to_numpy() for _, g in df[df.is_closed].groupby("origin") if len(g) >= 5]
    if len(groups) >= 2 and len({v for g in groups for v in g}) > 1:
        h, p = stats.kruskal(*groups)
        tests.append(("Kruskal–Wallis: 180 napos bevétel ~ forrás", float(h), float(p), len(groups) - 1, int(sum(len(g) for g in groups)), "a megkötött eladók bevétele eltér-e források szerint (>=5 szerződés)"))
    return channels, pd.DataFrame(tests, columns=TEST_COLUMNS)
