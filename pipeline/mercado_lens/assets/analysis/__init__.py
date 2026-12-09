"""Elemzések és következtetések: a mart táblákból olvasnak, az `analysis` sémába írnak.

A számítás a pipeline-ban fut (újrafuttatható, a lineage-gráfon látszik, a dashboard mindig a
friss számot mutatja); a notebook csak megjelenít és magyaráz.
"""
import pandas as pd
from dagster import AssetKey, MetadataValue, Output, asset

from ... import analytics, resources, review_text
from ... import config as settings

SCHEMA = "analysis"


def _write(df: pd.DataFrame, table: str) -> int:
    return resources.write_table(df, table, SCHEMA)


def _replay_day():
    return resources.scalar("select max(replay_day_end) from dq.replay_log")


def record_finding(question_no: int, question: str, headline: str, detail: str) -> None:
    """Egy elemzési kérdés szöveges következtetése (a dashboard és a notebook ezt jeleníti meg)."""
    with resources.engine().begin() as conn:
        conn.exec_driver_sql(
            f"""create table if not exists {SCHEMA}.findings (
                    question_no int primary key, question text, headline text, detail text,
                    replay_day date, updated_at timestamptz default now())"""
        )
        conn.exec_driver_sql(
            f"""insert into {SCHEMA}.findings (question_no, question, headline, detail, replay_day, updated_at)
                values (%s, %s, %s, %s, %s, now())
                on conflict (question_no) do update set question = excluded.question, headline = excluded.headline,
                    detail = excluded.detail, replay_day = excluded.replay_day, updated_at = now()""",
            (question_no, question, headline, detail, _replay_day()),
        )


def _metric(summary: pd.DataFrame, name: str, default=float("nan")) -> float:
    rows = summary.loc[summary["metric"] == name, "value"]
    return float(rows.iloc[0]) if len(rows) else default


def _num(value: float, digits: int = 0) -> str:
    """Szám magyar ezres tagolással (szóköz)."""
    return f"{value:,.{digits}f}".replace(",", " ")


def _p(value: float) -> str:
    """p-érték olvashatóan (a lebegőpontos 0 valójában 'nagyon kicsi')."""
    return "< 1e-300" if value == 0 else f"= {value:.3g}"


NOT_ENOUGH = "Még nincs elég adat az elemzéshez (a visszajátszás elején jár)."


# ---------------------------------------------------------------- 1. késés és távolság


@asset(group_name="analysis", deps=[AssetKey("fact_order"), AssetKey("dim_geography")],
       description="1. kérdés: mennyire rontja a késés és a távolság az értékelést? (Mann–Whitney, ordinális logit)")
def delay_effect(context) -> Output[None]:
    orders = resources.read_sql(
        """select o.review_score, o.delay_days, o.avg_distance_km, o.n_items,
                  o.freight_value_brl / nullif(o.items_value_brl, 0) as freight_ratio, g.region
           from mart.fact_order o
           left join mart.dim_geography g on g.geography_key = o.customer_geography_key
           where o.is_delivered and o.review_score is not null"""
    )
    coefs, summary = analytics.delay_effect(orders)
    _write(coefs, "delay_effect")
    _write(summary, "delay_effect_summary")
    if len(coefs):
        late = coefs.set_index("term").loc["late_days"]
        dist = coefs.set_index("term").loc["distance_100km"]
        headline = (
            f"A késés erősen rontja az értékelést: időben {_metric(summary, 'Átlagpontszám – időben'):.2f}, "
            f"késve {_metric(summary, 'Átlagpontszám – késett'):.2f} az átlagpontszám."
        )
        detail = (
            f"Mann–Whitney p {_p(_metric(summary, 'Mann–Whitney p-érték'))}, hatásméret r = "
            f"{_metric(summary, 'Hatásméret (rang-biszeriális r)'):.2f}. Az ordinális logit szerint minden további "
            f"késett nap {100 * (1 - late.odds_ratio):.1f}%-kal csökkenti a jobb pontszám esélyhányadosát "
            f"(OR = {late.odds_ratio:.3f}, p {_p(late.p_value)}); a távolság hatása 100 km-enként "
            f"OR = {dist.odds_ratio:.3f} (p {_p(dist.p_value)}), azaz a késéshez képest csekély. "
            "A kapcsolat dózisfüggő (lásd késési sávok), de összefüggés, nem bizonyított okozatiság."
        )
    else:
        headline, detail = NOT_ENOUGH, ""
    record_finding(1, "Mennyire rontja a késés és a nagy távolság az értékelést?", headline, detail)
    return Output(None, metadata={"rendelések": len(orders), "következtetés": headline,
                                  "együtthatók": MetadataValue.text(coefs.round(4).to_string(index=False))})


# ---------------------------------------------------------------- 2. piaci potenciál


@asset(group_name="analysis", deps=[AssetKey("mart_state_potential")],
       description="2. kérdés: mely államokban alacsony a rendelésszám a lakossághoz és a GDP-hez képest? (log-log regresszió)")
def state_potential(context) -> Output[None]:
    states = resources.read_sql(
        """select state, iso_code, state_name, region,
                  max(population) filter (where year = 2017) as population,
                  max(gdp_per_capita_brl) filter (where year = 2017) as gdp_per_capita_brl,
                  sum(orders) as orders, sum(revenue_brl) as revenue_brl
           from mart.mart_state_potential group by 1, 2, 3, 4"""
    )
    states = states.astype({"population": float, "gdp_per_capita_brl": float, "orders": float, "revenue_brl": float})
    potential, summary = analytics.state_potential(states)
    _write(potential, "state_potential")
    _write(summary, "state_potential_model")
    if len(potential):
        worst = potential.sort_values("performance_pct").head(3)
        biggest = potential.sort_values("potential_orders", ascending=False).head(3)
        headline = (
            "A fejlettségükhöz képest legkevesebbet rendelő államok: "
            + ", ".join(f"{r.state} ({r.performance_pct:+.0f}%)" for r in worst.itertuples()) + "."
        )
        detail = (
            f"A rendelés/fő erősen követi az egy főre jutó GDP-t (rugalmasság {_metric(summary, 'GDP-rugalmasság (meredekség)'):.2f}, "
            f"R² = {_metric(summary, 'R²'):.2f}). A legnagyobb abszolút kiaknázatlan rendelésmennyiség: "
            + ", ".join(f"{r.state} (~{_num(r.potential_orders)} rendelés)" for r in biggest.itertuples())
            + ". A népesség 2017-es becslés; a 2018-as IBGE-módszertanváltás miatt évek között nem hasonlítunk."
        )
    else:
        headline, detail = NOT_ENOUGH, ""
    record_finding(2, "Mely államokban alacsony a rendelésszám a lakossághoz és a GDP-hez képest?", headline, detail)
    return Output(None, metadata={"következtetés": headline})


# ---------------------------------------------------------------- 3. vásárlói szegmensek


@asset(group_name="analysis", deps=[AssetKey("mart_rfm")],
       description="3. kérdés: vásárlói szegmensek (RFM + KMeans, k a sziluett alapján), visszatérő vásárlók aránya.")
def customer_segments(context) -> Output[None]:
    rfm = resources.read_sql("select recency_days, frequency, monetary from mart.mart_rfm")
    profile, silhouettes, summary = analytics.customer_segments(rfm)
    _write(profile, "customer_segments")
    _write(silhouettes, "customer_segments_silhouette")
    _write(summary, "customer_summary")
    if len(profile):
        repeat = _metric(summary, "Visszatérő vevők aránya (%)")
        headline = f"A vevők mindössze {repeat:.1f}%-a tér vissza: a megtartás a piactér gyenge pontja."
        detail = (
            f"KMeans k = {int(_metric(summary, 'Választott klaszterszám (k)'))} (sziluett {_metric(summary, 'Sziluett-érték'):.2f}). "
            "Szegmensek: " + "; ".join(f"{r.label} – {100 * r.share:.0f}%" for r in profile.itertuples())
            + ". Mivel a gyakoriság alig szór, a szegmenseket főleg a frissesség és a kosárérték különíti el."
        )
    else:
        headline, detail = NOT_ENOUGH, ""
    record_finding(3, "Milyen vásárlói szegmensek vannak, és mekkora a visszatérők aránya?", headline, detail)
    return Output(None, metadata={"vevők": len(rfm), "következtetés": headline})


# ---------------------------------------------------------------- 4. előrejelzés


@asset(group_name="analysis", deps=[AssetKey("mart_kpi_daily"), AssetKey("dim_date")],
       description="4. kérdés: heti bevétel előrejelzése ünnep- és Black Friday-hatással, alapmodellekhez mérve, gördülő kiértékeléssel.")
def revenue_forecast(context) -> Output[None]:
    daily = resources.read_sql("select date_day, revenue_brl from mart.mart_kpi_daily where date_day >= '2017-01-02'")
    days = resources.read_sql("select date_day, is_holiday, is_black_friday from mart.dim_date")
    calendar = analytics.weekly_calendar(days)
    daily["date_day"] = pd.to_datetime(daily["date_day"])
    daily["week_start"] = daily["date_day"] - pd.to_timedelta(daily["date_day"].dt.day_of_week, unit="D")
    weekly = daily.groupby("week_start").agg(revenue=("revenue_brl", "sum"), days=("date_day", "count"))
    weekly = weekly[weekly["days"] == 7]["revenue"].astype(float)  # csak teljes hetek

    forecast, evaluation = analytics.rolling_forecast(weekly, calendar)
    if len(forecast):
        forecast["week_start"] = pd.to_datetime(forecast["week_start"])
    _write(forecast, "forecast")
    _write(evaluation, "forecast_eval")
    if len(evaluation):
        by_model = evaluation.set_index("model")
        ridge = by_model.loc["ridge"]
        best_baseline = by_model.drop(index="ridge")["mae"].idxmin()
        base = by_model.loc[best_baseline]
        verdict = "veri" if ridge.mae < base.mae else "nem veri"
        headline = (
            f"A Ridge-modell heti MAE-je {_num(ridge.mae)} BRL, a legjobb alapmodellé ({analytics.MODEL_LABELS[best_baseline]}) "
            f"{_num(base.mae)} BRL: a modell {verdict} az alapmodellt ({ridge.skill_vs_naive_pct:+.1f}% a naivhoz képest)."
        )
        detail = (
            f"Gördülő, időrendi kiértékelés {int(ridge.weeks)} héten (mindig csak a múltból tanul). Torzítás: Ridge "
            f"{_num(ridge.bias)}, alapmodell {_num(base.bias)} BRL/hét. "
            + "Korlát: kb. 85 hét adat és egyetlen teljes Black Friday (2017) áll rendelkezésre, ezért az "
            "ünnephatás becslése bizonytalan; az eredményt nem szépítjük."
        )
    else:
        headline, detail = NOT_ENOUGH, ""
    record_finding(4, "Hogyan alakul a heti bevétel, és jobb-e a modell az egyszerű alapmodellnél?", headline, detail)
    return Output(None, metadata={"hetek": len(weekly), "következtetés": headline,
                                  "kiértékelés": MetadataValue.text(evaluation.to_string(index=False))})


# ---------------------------------------------------------------- 5. marketingcsatornák


@asset(group_name="analysis", deps=[AssetKey("fact_seller_lead")],
       description="5. kérdés: mely marketingcsatornák és szegmensek hozzák a legtöbb bevételt termelő eladókat? (khi-négyzet, Kruskal–Wallis)")
def channel_performance(context) -> Output[None]:
    leads = resources.read_sql(
        "select origin, is_closed, days_to_close, has_sales, revenue_180d, business_segment from mart.fact_seller_lead"
    )
    channels, tests = analytics.channel_performance(leads)
    segments = (
        leads[leads["is_closed"].astype(bool)]
        .groupby("business_segment")
        .agg(closed_deals=("origin", "size"), sellers_with_sales=("has_sales", "sum"), revenue_180d_brl=("revenue_180d", "sum"))
        .reset_index()
        if len(leads)
        else pd.DataFrame(columns=["business_segment", "closed_deals", "sellers_with_sales", "revenue_180d_brl"])
    )
    if len(segments):
        segments["revenue_180d_brl"] = segments["revenue_180d_brl"].astype(float).round(2)
        segments["sellers_with_sales"] = segments["sellers_with_sales"].astype(int)
        segments["revenue_180d_per_deal_brl"] = (segments["revenue_180d_brl"] / segments["closed_deals"]).round(2)
        segments = segments.sort_values("revenue_180d_brl", ascending=False)
    _write(channels, "channel_performance")
    _write(tests, "channel_tests")
    _write(segments, "segment_performance")
    if len(channels) and channels["closed_deals"].sum() > 0:
        known = channels[channels["origin"] != "unknown"]
        top_rev = known.sort_values("revenue_180d_brl", ascending=False).head(2)
        top_conv = known[known["leads"] >= 100].sort_values("conversion_rate", ascending=False).head(1)
        top_seg = segments.head(3) if len(segments) else segments
        chi = tests[tests["test"].str.startswith("Khi")]
        headline = (
            "A legtöbb eladói bevételt hozó csatornák: "
            + " és ".join(f"{r.origin} ({_num(r.revenue_180d_brl)} BRL)" for r in top_rev.itertuples()) + "."
        )
        detail = (
            (f"Legjobb konverzió: {top_conv.iloc[0].origin} ({100 * top_conv.iloc[0].conversion_rate:.1f}%). " if len(top_conv) else "")
            + (f"A konverzió szignifikánsan függ a forrástól (khi² p {_p(chi.iloc[0].p_value)}). " if len(chi) else "")
            + ("Legtöbb bevételt hozó szegmensek: " + ", ".join(f"{r.business_segment} ({_num(r.revenue_180d_brl)} BRL)" for r in top_seg.itertuples()) + ". " if len(top_seg) else "")
            + "Korlát: a megkötött eladóknak csak egy része kezdett el értékesíteni az adatidőszak végéig."
        )
    else:
        headline, detail = NOT_ENOUGH, ""
    record_finding(5, "Mely marketingcsatornák és szegmensek hozzák a legtöbb bevételt termelő eladókat?", headline, detail)
    return Output(None, metadata={"leadek": len(leads), "következtetés": headline})


# ---------------------------------------------------------------- 6. panaszok szövege

TERM_COLUMNS = ["segment", "term", "term_hu", "doc_count", "bg_count", "score", "share_in_segment_pct", "share_in_background_pct"]

SEGMENTS = {
    "Negatív értékelés (1–2 pont)": {"range": {"review_score": {"lte": 2}}},
    "Késett szállítás": {"term": {"is_late": True}},
    "Pozitív értékelés (5 pont)": {"term": {"review_score": 5}},
}


def significant_terms(es, index: str) -> pd.DataFrame:
    """Elasticsearch significant_terms a 2–3 szavas kifejezéseken: mely kifejezések jellemzőek egy
    szegmensre az összes szöveges értékeléshez (háttér) képest – kvantitatív, nem csak gyakorisági
    felhő. A magyar megfelelő a DeepL-lel készült szótárból jön (ha a kifejezés már le van fordítva)."""
    rows = []
    if not es.indices.exists(index=index):
        return pd.DataFrame(columns=TERM_COLUMNS)
    background = {"term": {"has_comment": True}}
    for segment, condition in SEGMENTS.items():
        response = es.search(
            index=index,
            size=0,
            query={"bool": {"filter": [condition, background]}},
            aggs={"terms": {"significant_terms": {"field": "phrases", "size": 25, "min_doc_count": 15,
                                                  "background_filter": background}}},
        )
        terms = response["aggregations"]["terms"]
        for bucket in terms["buckets"]:
            rows.append(
                {
                    "segment": segment,
                    "term": bucket["key"],
                    "term_hu": review_text.translate(bucket["key"]),
                    "doc_count": bucket["doc_count"],
                    "bg_count": bucket["bg_count"],
                    "score": round(bucket["score"], 5),
                    "share_in_segment_pct": round(100 * bucket["doc_count"] / max(terms["doc_count"], 1), 2),
                    "share_in_background_pct": round(100 * bucket["bg_count"] / max(terms["bg_count"], 1), 2),
                }
            )
    return pd.DataFrame(rows, columns=TERM_COLUMNS)


@asset(group_name="analysis", deps=[AssetKey("reviews_search_index")],
       description="6. kérdés: milyen kifejezések jellemzők a negatív értékelésekre? (Elasticsearch significant_terms, 2–3 szavas kifejezések)")
def complaint_terms(context) -> Output[None]:
    terms = significant_terms(resources.elasticsearch(), settings.REVIEWS_INDEX)
    _write(terms, "complaint_terms")
    def listed(rows) -> str:
        return ", ".join(f"„{r.term}” ({r.term_hu})" if r.term_hu else f"„{r.term}”" for r in rows.itertuples())

    negative = terms[terms["segment"].str.startswith("Negatív")].head(8)
    if len(negative):
        headline = "A negatív értékelések legjellemzőbb kifejezései: " + listed(negative) + "."
        late = terms[terms["segment"] == "Késett szállítás"].head(6)
        detail = (
            "A panaszok zöme a meg nem érkezett vagy késő csomagról szól, nem a termék minőségéről. "
            + ("A késett szállítások értékeléseiben jellemző: " + listed(late) + ". " if len(late) else "")
            + "Szavak helyett 2–3 szavas kifejezéseket számolunk, mert egy szó a tagadás nélkül az ellenkezőjét sugallná. "
            + "Ez összhangban van az 1. kérdés eredményével: a logisztika a legfőbb elégedetlenségi forrás."
        )
    else:
        headline, detail = NOT_ENOUGH, ""
    record_finding(6, "Milyen gyakori kifejezések jelennek meg a negatív értékelésekben?", headline, detail)
    return Output(None, metadata={"kifejezések": len(terms), "következtetés": headline})


analysis_assets = [delay_effect, state_potential, customer_segments, revenue_forecast, channel_performance, complaint_terms]
