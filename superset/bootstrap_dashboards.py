"""Superset "dashboards as code": adatkapcsolat, datasetek (mentett mértékekkel), diagramok és
az 5 dashboard létrehozása a REST API-n keresztül – kattintás nélkül, újrafuttathatóan.

Megvárja, amíg a pipeline létrehozza a mart/analysis táblákat, majd a saját objektumait törli
és újra létrehozza (idempotens). Kézi újrafuttatás:  docker compose run --rm superset-init
"""
import json
import os
import sys
import time
import uuid

import psycopg2
import requests

BASE = os.environ.get("SUPERSET_URL", "http://superset:8088")
USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
PASSWORD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
PG = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "port": int(os.environ.get("POSTGRES_PORT_INTERNAL", "5432")),
    "user": os.environ.get("POSTGRES_USER", "bi"),
    "password": os.environ.get("POSTGRES_PASSWORD", "bi_password"),
    "dbname": "dwh",
}
KIBANA = os.environ.get("KIBANA_PUBLIC_URL", "http://localhost:5601")
DATABASE_NAME = "Mercado Lens DWH"
WAIT_MINUTES = int(os.environ.get("BOOTSTRAP_WAIT_MINUTES", "180"))

session = requests.Session()


def api(method: str, path: str, **kwargs):
    response = session.request(method, f"{BASE}/api/v1{path}", timeout=120, **kwargs)
    if response.status_code >= 400:
        raise RuntimeError(f"{method} {path} -> {response.status_code}: {response.text[:800]}")
    return response.json() if response.content else {}


def login() -> None:
    token = api("POST", "/security/login", json={"username": USER, "password": PASSWORD, "provider": "db", "refresh": True})
    session.headers.update({"Authorization": f"Bearer {token['access_token']}"})


def rison_all(page_size: int = 1000) -> dict:
    return {"q": f"(page_size:{page_size})"}


# ------------------------------------------------------------------ datasetek

D = "date_day"

VIRTUAL = {
    "v_orders": """
select
    o.order_id, o.purchase_date, o.order_status, o.is_delivered, o.is_canceled, o.is_late,
    o.delay_days, o.delay_bucket, o.delivery_days, o.review_score, o.avg_distance_km, o.distance_band,
    o.main_payment_type, o.max_installments, o.total_value_brl, o.total_value_usd, o.n_items,
    g.region, g.state as customer_state, g.state_name, g.iso_code, g.city_name as customer_city,
    d.is_holiday, d.is_black_friday, d.is_weekend
from mart.fact_order o
left join mart.dim_geography g on g.geography_key = o.customer_geography_key
left join mart.dim_date d on d.date_day = o.purchase_date
""",
    "v_order_items": """
select
    i.order_id, i.purchase_date, i.price_brl, i.freight_brl, i.price_usd, i.freight_ratio, i.distance_km,
    p.category_en as category, p.weight_class,
    cg.region, cg.state as customer_state, cg.state_name, cg.iso_code, cg.city_name as customer_city,
    cg.state_population,
    sg.state as seller_state, sg.city_name as seller_city, s.seller_id
from mart.fact_order_item i
left join mart.dim_product p on p.product_key = i.product_key
left join mart.dim_geography cg on cg.geography_key = i.customer_geography_key
left join mart.dim_seller s on s.seller_key = i.seller_key
left join mart.dim_geography sg on sg.geography_key = s.geography_key
where not i.is_canceled
""",
    "v_forecast": """
select week_start, model as series, kind, prediction as value from analysis.forecast
union all
select distinct week_start, 'Tényadat' as series, 'tény' as kind, actual as value
from analysis.forecast where actual is not null
""",
    "v_gx_results": """
select validated_at, replay_day, asset, suite, expectation, coalesce(column_name, '') as column_name,
       success, severity, element_count, unexpected_count, coalesce(details, '') as details
from dq.validation_results
""",
}

# név -> (séma, fő időoszlop, mentett mértékek [(név, SQL, felirat, formátum)])
DATASETS = {
    "mart_kpi_daily": ("mart", D, [
        ("revenue_brl", "SUM(revenue_brl)", "Bevétel (BRL)", ",.0f"),
        ("revenue_usd", "SUM(revenue_usd)", "Bevétel (USD)", ",.0f"),
        ("revenue_real_brl", "SUM(revenue_real_brl)", "Reál bevétel (BRL, legfrissebb árakon)", ",.0f"),
        ("orders", "SUM(orders)", "Rendelések", ",.0f"),
        ("avg_basket_brl", "SUM(revenue_brl) / NULLIF(SUM(valid_orders), 0)", "Átlagos kosár (BRL)", ",.2f"),
        ("late_rate", "SUM(late_orders)::float / NULLIF(SUM(delivered_orders), 0)", "Késési arány", ".1%"),
        ("cancel_rate", "SUM(canceled_orders)::float / NULLIF(SUM(orders), 0)", "Lemondási arány", ".2%"),
        ("avg_review_score", "SUM(review_score_sum)::float / NULLIF(SUM(reviews), 0)", "Átlagos értékelés", ".2f"),
        ("avg_delivery_days", "SUM(delivery_days_sum)::float / NULLIF(SUM(delivered_orders), 0)", "Átl. szállítási idő (nap)", ".1f"),
    ]),
    "v_orders": (None, "purchase_date", [
        ("orders", "COUNT(*)", "Rendelések", ",.0f"),
        ("late_rate", "AVG(CASE WHEN is_delivered THEN is_late::int END)", "Késési arány", ".1%"),
        ("avg_review_score", "AVG(review_score)", "Átlagos értékelés", ".2f"),
        ("low_score_share", "AVG(CASE WHEN review_score IS NOT NULL THEN (review_score <= 2)::int END)", "1–2 pontos értékelések aránya", ".1%"),
        ("avg_delivery_days", "AVG(delivery_days)", "Átl. szállítási idő (nap)", ".1f"),
        ("revenue_brl", "SUM(total_value_brl)", "Bevétel (BRL)", ",.0f"),
    ]),
    "v_order_items": (None, "purchase_date", [
        ("revenue_brl", "SUM(price_brl + freight_brl)", "Bevétel (BRL)", ",.0f"),
        ("items", "COUNT(*)", "Tételek", ",.0f"),
        ("orders", "COUNT(DISTINCT order_id)", "Rendelések", ",.0f"),
        ("avg_distance_km", "AVG(distance_km)", "Átl. távolság (km)", ",.0f"),
        # arányosított mutató: állam szerinti bontásban értelmes (a népesség államonként egy érték)
        ("revenue_per_1000_brl", "SUM(price_brl + freight_brl) * 1000.0 / NULLIF(MAX(state_population), 0)",
         "Bevétel 1000 lakosra (BRL)", ",.0f"),
    ]),
    "mart_delivery_satisfaction": ("mart", None, []),
    "mart_state_potential": ("mart", "year_start", []),
    "mart_rfm": ("mart", None, [
        ("customers", "COUNT(*)", "Vevők", ",.0f"),
        ("repeat_share", "AVG(is_repeat_customer::int)", "Visszatérő vevők aránya", ".2%"),
        ("avg_monetary", "AVG(monetary)", "Átlagos költés (BRL)", ",.2f"),
    ]),
    "mart_funnel": ("mart", None, []),
    "fact_seller_lead": ("mart", "first_contact_date", [
        ("leads", "COUNT(*)", "Leadek", ",.0f"),
        ("closed_deals", "SUM(is_closed::int)", "Megkötött szerződések", ",.0f"),
        ("conversion_rate", "AVG(is_closed::int)", "Lead → szerződés konverzió", ".1%"),
    ]),
    "delay_effect": ("analysis", None, []),
    "delay_effect_summary": ("analysis", None, []),
    "state_potential": ("analysis", None, []),
    "state_potential_model": ("analysis", None, []),
    "customer_segments": ("analysis", None, []),
    "customer_summary": ("analysis", None, []),
    "v_forecast": (None, "week_start", []),
    "forecast_eval": ("analysis", None, []),
    "channel_performance": ("analysis", None, []),
    "channel_tests": ("analysis", None, []),
    "segment_performance": ("analysis", None, []),
    "complaint_terms": ("analysis", None, []),
    "findings": ("analysis", None, []),
    "dq_quarantine_daily": ("dq", "replay_day", []),
    "dq_pipeline_status": ("dq", None, []),
    "replay_log": ("dq", "finished_at", []),
    "v_gx_results": (None, "validated_at", []),
}

REQUIRED_TABLES = sorted(
    {f"{schema}.{name}" for name, (schema, _, _) in DATASETS.items() if schema}
    | {"mart.fact_order", "mart.fact_order_item", "mart.dim_geography", "mart.dim_date", "mart.dim_product",
       "mart.dim_seller", "analysis.forecast", "dq.validation_results"}
)


def wait_for_tables() -> None:
    """A dashboardok a pipeline által létrehozott táblákra épülnek: megvárjuk őket."""
    deadline = time.time() + WAIT_MINUTES * 60
    while True:
        try:
            with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
                missing = []
                for table in REQUIRED_TABLES:
                    cur.execute("select to_regclass(%s)", (table,))
                    if cur.fetchone()[0] is None:
                        missing.append(table)
        except psycopg2.Error as exc:
            missing = [f"(nincs kapcsolat: {exc})"]
        if not missing:
            print("Minden szükséges tábla megvan.", flush=True)
            return
        if time.time() > deadline:
            sys.exit(f"Időtúllépés: még mindig hiányzik: {missing}")
        print(f"Várakozás a pipeline-ra, még hiányzik {len(missing)} tábla (pl. {missing[0]})...", flush=True)
        time.sleep(20)


def state_sign_colors() -> dict[str, str]:
    """A szórásdiagram államai a térképpel egyező jelentésű színt kapnak: vörös, ha az állam a GDP
    alapján vártnál kevesebbet rendel, kék, ha többet (a divergáló skála két karjának sötét vége)."""
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute("select state, performance_pct from analysis.state_potential")
        return {state: ("#b2182b" if pct < 0 else "#2166ac") for state, pct in cur.fetchall() if pct is not None}


def ensure_database() -> int:
    uri = f"postgresql+psycopg2://{PG['user']}:{PG['password']}@{PG['host']}:{PG['port']}/dwh"
    for row in api("GET", "/database/", params=rison_all())["result"]:
        if row["database_name"] == DATABASE_NAME:
            return row["id"]
    return api("POST", "/database/", json={"database_name": DATABASE_NAME, "sqlalchemy_uri": uri, "expose_in_sqllab": True})["id"]


def cleanup(dashboard_slugs: list[str], chart_names: set[str]) -> None:
    """A korábbi futás objektumainak törlése (csak a sajátjainké)."""
    for row in api("GET", "/dashboard/", params=rison_all())["result"]:
        if row.get("slug") in dashboard_slugs:
            api("DELETE", f"/dashboard/{row['id']}")
    datasets = [
        row for row in api("GET", "/dataset/", params=rison_all())["result"]
        if row["table_name"] in DATASETS and row["database"]["database_name"] == DATABASE_NAME
    ]
    dataset_ids = {row["id"] for row in datasets}
    # minden diagram, amely a saját dataseteinkre épül (az átnevezett, régi nevű diagramok is)
    for row in api("GET", "/chart/", params=rison_all())["result"]:
        if row["slice_name"] in chart_names or row.get("datasource_id") in dataset_ids:
            api("DELETE", f"/chart/{row['id']}")
    for row in datasets:
        api("DELETE", f"/dataset/{row['id']}")


def create_datasets(database_id: int) -> dict[str, int]:
    ids = {}
    for name, (schema, dttm, metrics) in DATASETS.items():
        payload = {"database": database_id, "table_name": name, "schema": schema or "mart"}
        if name in VIRTUAL:
            payload["sql"] = VIRTUAL[name].strip()
        dataset_id = api("POST", "/dataset/", json=payload)["id"]
        update = {}
        if metrics:
            update["metrics"] = [
                {"metric_name": m, "expression": sql, "verbose_name": label, "d3format": fmt} for m, sql, label, fmt in metrics
            ]
        if dttm:
            update["main_dttm_col"] = dttm
        if update:
            api("PUT", f"/dataset/{dataset_id}", json=update)
        ids[name] = dataset_id
    return ids


# ------------------------------------------------------------------ diagram-építők


def sql_metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "hasCustomLabel": True,
            "optionName": "metric_" + uuid.uuid5(uuid.NAMESPACE_OID, sql + label).hex[:12]}


def time_filter(column: str) -> dict:
    return {"clause": "WHERE", "comparator": "No filter", "expressionType": "SIMPLE", "operator": "TEMPORAL_RANGE", "subject": column}


def where(sql: str) -> dict:
    return {"clause": "WHERE", "expressionType": "SQL", "sqlExpression": sql}


def big_number(metric, fmt=",.0f", subheader="", filters=None):
    return "big_number_total", {"metric": metric, "y_axis_format": fmt, "subheader": subheader, "header_font_size": 0.4,
                                "adhoc_filters": filters or []}


def line(x, metrics, groupby=None, grain="P1W", fmt="SMART_NUMBER", filters=None, y_title=""):
    return "echarts_timeseries_line", {
        "x_axis": x, "time_grain_sqla": grain, "metrics": metrics, "groupby": groupby or [], "row_limit": 10000,
        "adhoc_filters": filters or [], "y_axis_format": fmt, "show_legend": True, "rich_tooltip": True,
        "markerEnabled": False, "x_axis_time_format": "smart_date", "y_axis_title": y_title, "y_axis_title_margin": 40,
        "truncateYAxis": False, "seriesType": "line", "zoomable": False,
    }


def bar(x, metrics, groupby=None, fmt="SMART_NUMBER", filters=None, horizontal=False, sort_by_metric=False,
        limit=100, stack=None, grain=None, y_title=""):
    params = {
        "x_axis": x, "metrics": metrics, "groupby": groupby or [], "row_limit": limit, "adhoc_filters": filters or [],
        "y_axis_format": fmt, "show_legend": bool(groupby) or len(metrics) > 1, "show_value": not groupby,
        "orientation": "horizontal" if horizontal else "vertical", "rich_tooltip": True,
        "x_axis_sort_asc": not sort_by_metric, "y_axis_title": y_title, "y_axis_title_margin": 40, "truncateYAxis": False,
    }
    if sort_by_metric:
        first = metrics[0]
        params["x_axis_sort"] = first["label"] if isinstance(first, dict) else first
    if stack:
        params["stack"] = stack
    if grain:
        params["time_grain_sqla"] = grain
        params["x_axis_time_format"] = "smart_date"
    return "echarts_timeseries_bar", params


def pie(groupby, metric, filters=None):
    return "pie", {"groupby": groupby, "metric": metric, "row_limit": 25, "adhoc_filters": filters or [], "donut": True,
                   "show_labels": True, "label_type": "key_percent", "show_legend": True, "legendOrientation": "right",
                   "number_format": "SMART_NUMBER", "sort_by_metric": True, "labels_outside": True, "outerRadius": 65, "innerRadius": 35}


def table(columns, order_by=None, filters=None, limit=200, formats=None):
    return "table", {
        "query_mode": "raw", "all_columns": columns, "adhoc_filters": filters or [], "row_limit": limit,
        "order_by_cols": [json.dumps(order_by)] if order_by else [], "server_pagination": False, "page_length": 0,
        "table_timestamp_format": "%Y-%m-%d", "show_cell_bars": False, "include_search": False,
        "column_config": {c: {"d3NumberFormat": f} for c, f in (formats or {}).items()},
    }


def agg_table(groupby, metrics, filters=None, limit=500, sort_metric=None):
    return "table", {
        "query_mode": "aggregate", "groupby": groupby, "metrics": metrics, "adhoc_filters": filters or [],
        "row_limit": limit, "order_desc": True, "timeseries_limit_metric": sort_metric or metrics[0],
        "server_pagination": False, "page_length": 25, "show_cell_bars": True, "include_search": True,
        "table_timestamp_format": "%Y-%m-%d",
    }


def country_map(entity, metric, fmt="SMART_NUMBER", scheme="schemeBlues", filters=None):
    return "country_map", {"select_country": "brazil", "entity": entity, "metric": metric, "number_format": fmt,
                           "linear_color_scheme": scheme, "adhoc_filters": filters or []}


def treemap(groupby, metric, filters=None):
    return "treemap_v2", {"groupby": groupby, "metric": metric, "row_limit": 500, "adhoc_filters": filters or [],
                          "show_labels": True, "show_upper_labels": True, "label_type": "key_value", "number_format": "SMART_NUMBER"}


def bubble(entity, x, y, size, x_title="", y_title="", log_x=False, log_y=False, x_fmt="SMART_NUMBER", y_fmt="SMART_NUMBER"):
    """Szórásdiagram (kapcsolat két mérőszám között), a buborék mérete egy harmadik mérőszám."""
    return "bubble_v2", {
        "entity": entity, "x": x, "y": y, "size": size, "row_limit": 100, "max_bubble_size": "25",
        "logXAxis": log_x, "logYAxis": log_y, "x_axis_label": x_title, "y_axis_label": y_title,
        "x_axis_title_margin": 30, "y_axis_title_margin": 50, "xAxisFormat": x_fmt, "y_axis_format": y_fmt,
        "truncateXAxis": False, "truncateYAxis": False, "show_legend": False, "opacity": 0.7,
    }


def histogram(column, bins=30, x_title="", y_title="", filters=None):
    """Hisztogram (eloszlás)."""
    return "histogram_v2", {
        "column": column, "groupby": [], "bins": bins, "normalize": False, "cumulative": False,
        "x_axis_title": x_title, "y_axis_title": y_title, "show_value": False, "show_legend": False,
        "adhoc_filters": filters or [], "row_limit": 200000,
    }


# Színskálák a tanult szabályok szerint: nagyság -> egyszínű, világostól sötétig;
# előjeles eltérés -> divergáló, két ellentétes szín semleges szürke középponttal.
SEQUENTIAL = "schemeBlues"
SEQUENTIAL_BAD = "oranges"        # "rossz" irányú nagyság (késési arány): egyirányú, világostól sötétig
DIVERGING = "superset_div_1"     # vörös <- szürke -> kék


def md(text: str) -> tuple[str, dict]:
    return "markdown", {"code": text}


TF_KPI = [time_filter(D)]
# Az Olist-adat 2016 végén hiányos (okt. 11. – jan. 4. között gyakorlatilag nincs rendelés), ezért a trendvonalak 2017-től indulnak.
# A heti trendvonalak 2017-től indulnak, és a még hiányos utolsó hetet nem rajzolják ki (különben hamis zuhanás látszik).
TREND_FROM_2017 = [where("date_day >= '2017-01-01' AND is_complete_week")]
NOMINAL, REAL = "Nominális bevétel (BRL)", "Reál bevétel (BRL, legfrissebb árakon)"
# kategorikus színek a referencia-paletta első két (validált) helyéről: kék, narancs
REVENUE_COLORS = {NOMINAL: "#257de0", REAL: "#f47230"}
TF_ORD = [time_filter("purchase_date")]
MAX = lambda col, label: sql_metric(f"MAX({col})", label)  # noqa: E731  (egysoros táblák értékéhez)

# Előrejelzés: csak a tény, a modell és a legjobb egyszerű alapmodell (spagetti helyett kiemelés).
FORECAST_SERIES = {
    "Tényadat": "#191919",                                   # tény: szinte fekete
    "Ridge-regresszió (késleltetések + naptár)": "#257de0",  # kiemelt sorozat: kék
    "Alapmodell: előző hét": "#8a8a8a",                      # összehasonlítás: szürke
}
FORECAST_SERIES_FILTER = "series IN (" + ", ".join("'" + k.replace("'", "''") + "'" for k in FORECAST_SERIES) + ")"

# dashboard -> sorok; egy elem: (cím, dataset, (viz_type, params), szélesség[1..12], magasság)
DASHBOARDS = [
    {
        "title": "1. Értékesítés",
        "slug": "ertekesites",
        "label_colors": REVENUE_COLORS,
        "state_filter": "v_order_items",
        "time_filter": True,
        "rows": [
            [
                ("Bevétel (BRL)", "mart_kpi_daily", big_number("revenue_brl", filters=TF_KPI), 3, 16),
                ("Rendelések", "mart_kpi_daily", big_number("orders", filters=TF_KPI), 2, 16),
                ("Átlagos kosár (BRL)", "mart_kpi_daily", big_number("avg_basket_brl", ",.2f", filters=TF_KPI), 2, 16),
                ("Bevétel (USD)", "mart_kpi_daily", big_number("revenue_usd", subheader="a vásárlás napi árfolyamán", filters=TF_KPI), 2, 16),
                ("Reál bevétel (BRL)", "mart_kpi_daily", big_number("revenue_real_brl", subheader="inflációval korrigálva", filters=TF_KPI), 3, 16),
            ],
            [
                ("Heti bevétel 2017-től: gyors növekedés, kiugró Black Friday (BRL)", "mart_kpi_daily",
                 line(D, [sql_metric("SUM(revenue_brl)", NOMINAL), sql_metric("SUM(revenue_real_brl)", REAL)],
                      filters=TF_KPI + TREND_FROM_2017, y_title="BRL / hét"), 8, 50),
                ("Ünnepnapok és Black Friday: napi forgalom", "mart_kpi_daily",
                 table([D, "holiday_name", "is_black_friday", "orders", "revenue_brl"], order_by=[D, False],
                       filters=TF_KPI + [where("is_holiday OR is_black_friday")], formats={"revenue_brl": ",.0f"}), 4, 50),
            ],
            [
                ("Bevétel 1000 lakosra államonként (BRL)", "v_order_items",
                 country_map("iso_code", "revenue_per_1000_brl", ",.0f", SEQUENTIAL, filters=TF_ORD), 5, 56),
                ("Top 15 termékkategória bevétel szerint (BRL)", "v_order_items",
                 bar("category", ["revenue_brl"], filters=TF_ORD, horizontal=True, sort_by_metric=True, limit=15, fmt=",.0f"), 7, 56),
            ],
            [
                ("Bevétel régiónként és államonként", "v_order_items",
                 agg_table(["region", "customer_state"], ["revenue_brl", "orders", "avg_distance_km"], filters=TF_ORD), 6, 56),
                ("Bevétel régió és állam szerint", "v_order_items", treemap(["region", "customer_state"], "revenue_brl", filters=TF_ORD), 6, 56),
            ],
            [
                ("Fő következtetések", "findings",
                 table(["question_no", "question", "headline", "detail", "replay_day"], order_by=["question_no", True]), 12, 60),
            ],
        ],
    },
    {
        "title": "2. Logisztika és elégedettség",
        "slug": "logisztika",
        "state_filter": "v_orders",
        "time_filter": True,
        "rows": [
            [
                ("Késési arány", "v_orders", big_number("late_rate", ".1%", "a kiszállított rendelések között", TF_ORD), 3, 16),
                ("Átl. szállítási idő (nap)", "v_orders", big_number("avg_delivery_days", ".1f", filters=TF_ORD), 3, 16),
                ("Átlagos értékelés", "v_orders", big_number("avg_review_score", ".2f", "1–5 skálán", TF_ORD), 3, 16),
                ("1–2 pontos értékelések aránya", "v_orders", big_number("low_score_share", ".1%", filters=TF_ORD), 3, 16),
            ],
            [
                ("Minél nagyobb a késés, annál rosszabb az értékelés", "v_orders",
                 bar("delay_bucket", ["avg_review_score"], filters=TF_ORD + [where("delay_bucket IS NOT NULL")], fmt=".2f",
                     y_title="Átlagos értékelés (1–5)"), 6, 50),
                ("A vevő–eladó távolság alig befolyásolja az értékelést", "v_orders",
                 bar("distance_band", ["avg_review_score"], filters=TF_ORD + [where("distance_band IS NOT NULL")], fmt=".2f",
                     y_title="Átlagos értékelés (1–5)"), 6, 50),
            ],
            [
                ("Késési arány államonként: északkeleten kétszer gyakoribb", "v_orders",
                 country_map("iso_code", "late_rate", ".1%", SEQUENTIAL_BAD, TF_ORD), 5, 56),
                ("A szállítási idő eloszlása (nap)", "v_orders",
                 histogram("delivery_days", bins=30, x_title="Szállítási idő (nap)", y_title="Rendelések",
                           filters=TF_ORD + [where("is_delivered AND delivery_days <= 60")]), 7, 56),
            ],
            [
                ("Késési arány hetente (2017-től)", "mart_kpi_daily",
                 line(D, ["late_rate"], fmt=".0%", filters=TF_KPI + TREND_FROM_2017, y_title="Késési arány"), 4, 44),
                ("Átlagos értékelés hetente (2017-től)", "mart_kpi_daily",
                 line(D, ["avg_review_score"], fmt=".2f", filters=TF_KPI + TREND_FROM_2017, y_title="Átlagos értékelés (1–5)"), 4, 44),
                ("Késési sávok: rendelésszám és átlagos szállítási idő", "mart_delivery_satisfaction",
                 table(["delay_bucket", "orders", "avg_review_score", "low_score_share", "avg_delivery_days", "avg_distance_km"],
                       order_by=["delay_bucket", True], formats={"low_score_share": ".1%"}), 4, 44),
            ],
            [
                ("Mi befolyásolja az értékelést? (esélyhányadosok)", "delay_effect",
                 table(["label", "odds_ratio", "ci_low", "ci_high", "p_value"],
                       formats={"odds_ratio": ".3f", "ci_low": ".3f", "ci_high": ".3f", "p_value": ".2e"}), 7, 44),
                ("Szignifikancia-teszt és hatásméret", "delay_effect_summary", table(["metric", "value", "note"], formats={"value": ",.4~f"}), 5, 44),
            ],
            [
                ("Szöveges elemzés", None, md(
                    "### Szöveges elemzés\n"
                    f"Az értékelések szövegének elemzése: [Kibana – Értékelések, szövegelemzés]({KIBANA}/app/dashboards#/view/mercado-reviews)"), 4, 40),
                ("A negatív és a késett rendelések értékeléseire jellemző kifejezések", "complaint_terms",
                 table(["segment", "term", "term_hu", "doc_count", "share_in_segment_pct", "share_in_background_pct", "score"],
                       order_by=["score", False], filters=[where("segment <> 'Pozitív értékelés (5 pont)'")], limit=50), 8, 40),
            ],
        ],
    },
    {
        "title": "3. Piac és előrejelzés",
        "slug": "piac",
        "label_colors": FORECAST_SERIES,
        "state_filter": None,
        "time_filter": False,
        "rows": [
            [
                ("Rendelés 1000 lakosra államonként", "state_potential", country_map("iso_code", MAX("orders_per_1000", "Rendelés / 1000 fő"), ".2f", SEQUENTIAL), 6, 56),
                ("Az északi államok a GDP-jük alapján vártnál kevesebbet rendelnek (vörös: elmarad, kék: felülmúlja)", "state_potential",
                 country_map("iso_code", MAX("performance_pct_capped", "Eltérés a várttól (%, szimmetrikusan levágva)"), "+.0f", DIVERGING), 6, 56),
            ],
            [
                ("Eltérés a GDP alapján várt rendelésszámtól államonként (%)", "state_potential",
                 bar("state", [MAX("performance_pct", "Eltérés a várttól (%)")], sort_by_metric=True, fmt="+.0f"), 7, 50),
                ("A legnagyobb kiaknázatlan piacok", "state_potential",
                 table(["state_name", "gdp_per_capita_brl", "orders_per_1000", "expected_orders_per_1000", "performance_pct", "potential_orders"],
                       order_by=["potential_orders", False], limit=12,
                       formats={"gdp_per_capita_brl": ",.0f", "orders_per_1000": ".2f", "expected_orders_per_1000": ".2f",
                                "performance_pct": "+.0f", "potential_orders": ",.0f"}), 5, 50),
            ],
            [
                ("Heti bevétel-előrejelzés: a modell alig jobb a naiv alapmodellnél", "v_forecast",
                 line("week_start", [sql_metric("SUM(value)", "Heti bevétel (BRL)")], groupby=["series"],
                      filters=[time_filter("week_start"), where(FORECAST_SERIES_FILTER)], y_title="BRL / hét"), 8, 56),
                ("Előrejelzési hiba modellenként", "forecast_eval",
                 table(["model_label", "weeks", "mae", "bias", "mape_pct", "skill_vs_naive_pct"], order_by=["mae", True],
                       formats={"mae": ",.0f", "bias": "+,.0f", "mape_pct": ".1f", "skill_vs_naive_pct": "+.1f"}), 4, 56),
            ],
            [
                ("Gazdagabb államban többet rendelnek (buborék: népesség; vörös: a vártnál kevesebb)", "state_potential",
                 bubble("state", MAX("gdp_per_capita_brl", "Egy főre jutó GDP (BRL)"), MAX("orders_per_1000", "Rendelés / 1000 fő"),
                        MAX("population", "Népesség"), x_title="Egy főre jutó GDP (BRL, 2017, log)", y_title="Rendelés / 1000 fő (log)",
                        log_x=True, log_y=True, x_fmt=",.0f", y_fmt=".2f"), 8, 56),
                ("A GDP-modell jellemzői", "state_potential_model", table(["metric", "value", "note"], formats={"value": ",.4~f"}), 4, 56),
            ],
        ],
    },
    {
        "title": "4. Vásárlók és marketing",
        "slug": "vasarlok",
        "state_filter": None,
        "time_filter": False,
        "rows": [
            [
                ("Vevők", "mart_rfm", big_number("customers"), 3, 16),
                ("Visszatérő vevők aránya", "mart_rfm", big_number("repeat_share", ".2%", "több mint egy rendelés"), 3, 16),
                ("Marketing-leadek", "fact_seller_lead", big_number("leads"), 3, 16),
                ("Lead → szerződés konverzió", "fact_seller_lead", big_number("conversion_rate", ".1%"), 3, 16),
            ],
            [
                ("RFM-szegmensek: a legtöbb vevő egyszer vásárol", "mart_rfm",
                 bar("segment", ["customers"], sort_by_metric=True, fmt=",.0f", horizontal=True), 5, 50),
                ("Vásárlói klaszterek", "customer_segments",
                 table(["label", "customers", "share", "avg_recency_days", "avg_frequency", "avg_monetary", "repeat_share"],
                       order_by=["customers", False], formats={"share": ".1%", "repeat_share": ".1%", "avg_monetary": ",.2f"}), 7, 50),
            ],
            [
                ("Lead → szerződés konverzió marketingforrásonként", "channel_performance",
                 bar("origin", [MAX("conversion_rate", "Konverzió")], sort_by_metric=True, fmt=".1%", horizontal=True), 6, 50),
                ("A megkötött eladók 180 napos bevétele forrásonként (BRL)", "channel_performance",
                 bar("origin", [MAX("revenue_180d_brl", "180 napos bevétel (BRL)")], sort_by_metric=True, fmt=",.0f", horizontal=True), 6, 50),
            ],
            [
                ("Csatornák teljesítménye", "channel_performance",
                 table(["origin", "leads", "closed_deals", "conversion_rate", "ci_low", "ci_high", "median_days_to_close",
                        "sellers_with_sales", "revenue_180d_brl", "revenue_180d_per_deal_brl"], order_by=["revenue_180d_brl", False],
                       formats={"conversion_rate": ".1%", "ci_low": ".1%", "ci_high": ".1%", "revenue_180d_brl": ",.0f",
                                "revenue_180d_per_deal_brl": ",.0f"}), 7, 50),
                ("Legtöbb bevételt hozó üzleti szegmensek (BRL, 180 nap)", "segment_performance",
                 bar("business_segment", [MAX("revenue_180d_brl", "180 napos bevétel (BRL)")], sort_by_metric=True, fmt=",.0f",
                     horizontal=True, limit=12), 5, 50),
            ],
            [
                ("Statisztikai próbák", "channel_tests", table(["test", "statistic", "p_value", "dof", "n", "note"],
                                                              formats={"statistic": ",.2f", "p_value": ".2e"}), 7, 28),
                ("Vevői összefoglaló", "customer_summary", table(["metric", "value", "note"], formats={"value": ",.2~f"}), 5, 28),
            ],
        ],
    },
    {
        "title": "5. Adatminőség",
        "slug": "adatminoseg",
        "state_filter": None,
        "time_filter": False,
        "rows": [
            [
                ("Az adattárház állapota", "dq_pipeline_status", table(["metric", "value"], order_by=["sort_order", True]), 5, 50),
                ("Teljesült minőségi elvárások", "v_gx_results",
                 big_number(sql_metric("AVG(success::int)", "Teljesült elvárások aránya"), ".2%", "a beérkező adagokon"), 2, 25),
                ("Megbukott minőségi elvárások", "v_gx_results",
                 big_number(sql_metric("SUM((NOT success)::int)", "Megbukott elvárások"), ",.0f", "a beérkező adagokon"), 2, 25),
                ("Karanténba került sorok", "dq_quarantine_daily", big_number(sql_metric("SUM(rows)", "Karanténba került sorok")), 3, 25),
            ],
            [
                ("Karanténba került sorok a betöltés napja szerint, okonként", "dq_quarantine_daily",
                 bar("replay_day", [sql_metric("SUM(rows)", "Sorok")], groupby=["invalid_reason"], stack="Stack", grain="P1D",
                     filters=[time_filter("replay_day")], y_title="Sorok"), 7, 50),
                ("Karantén okok megoszlása", "dq_quarantine_daily", pie(["source_table", "invalid_reason"], sql_metric("SUM(rows)", "Sorok")), 5, 50),
            ],
            [
                ("Minőségi elvárások a beérkező adatokon", "v_gx_results",
                 agg_table(["asset", "suite", "expectation", "column_name", "severity"],
                           [sql_metric("COUNT(*)", "Futások"), sql_metric("SUM((NOT success)::int)", "Bukások"),
                            sql_metric("SUM(unexpected_count)", "Hibás sorok"), sql_metric("MAX(validated_at)", "Utolsó futás")],
                           sort_metric=sql_metric("SUM((NOT success)::int)", "Bukások")), 7, 56),
                ("Legutóbbi megbukott elvárások", "v_gx_results",
                 table(["validated_at", "replay_day", "suite", "expectation", "column_name", "severity", "details"],
                       order_by=["validated_at", False], filters=[where("NOT success")], limit=50), 5, 56),
            ],
            [
                ("Napi feldolgozási idő (mp)", "replay_log",
                 line("finished_at", [sql_metric("MAX(duration_seconds)", "Feldolgozási idő (mp)")], grain="PT1M",
                      filters=[time_filter("finished_at"), where("days = 1")], fmt=".0f", y_title="Másodperc"), 7, 44),
                ("Betöltési napló", "replay_log",
                 table(["finished_at", "replay_day_start", "replay_day_end", "days", "duration_seconds", "indexed_reviews"],
                       order_by=["finished_at", False], limit=30, formats={"duration_seconds": ".1f"}), 5, 44),
            ],
        ],
    },
]


# ------------------------------------------------------------------ dashboard-összerakás


def build_dashboard(spec: dict, dataset_ids: dict[str, int]) -> int:
    dashboard_id = api("POST", "/dashboard/", json={"dashboard_title": spec["title"], "slug": spec["slug"], "published": True})["id"]
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": spec["title"]}},
    }
    for r, row in enumerate(spec["rows"]):
        row_id = f"ROW-{spec['slug']}-{r}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for c, (title, dataset, (viz_type, params), width, height) in enumerate(row):
            if viz_type == "markdown":
                component_id = f"MARKDOWN-{spec['slug']}-{r}-{c}"
                position[component_id] = {"type": "MARKDOWN", "id": component_id, "children": [],
                                          "parents": ["ROOT_ID", "GRID_ID", row_id],
                                          "meta": {"width": width, "height": height, "code": params["code"]}}
            else:
                dataset_id = dataset_ids[dataset]
                full = dict(params, viz_type=viz_type, datasource=f"{dataset_id}__table")
                chart_id = api("POST", "/chart/", json={
                    "slice_name": title, "viz_type": viz_type, "datasource_id": dataset_id, "datasource_type": "table",
                    "params": json.dumps(full), "dashboards": [dashboard_id]})["id"]
                component_id = f"CHART-{spec['slug']}-{r}-{c}"
                position[component_id] = {"type": "CHART", "id": component_id, "children": [],
                                          "parents": ["ROOT_ID", "GRID_ID", row_id],
                                          "meta": {"chartId": chart_id, "width": width, "height": height, "sliceName": title}}
            position[row_id]["children"].append(component_id)

    filters = []
    scope = {"rootPath": ["ROOT_ID"], "excluded": []}
    if spec["time_filter"]:
        filters.append({
            "id": f"NATIVE_FILTER-{spec['slug']}-time", "name": "Időszak", "filterType": "filter_time", "type": "NATIVE_FILTER",
            "targets": [{}], "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "controlValues": {}, "cascadeParentIds": [], "scope": scope, "description": "A rendelés napja szerint",
        })
    if spec["state_filter"]:
        for column, name in (("region", "Régió"), ("customer_state", "Vevő állama")):
            filters.append({
                "id": f"NATIVE_FILTER-{spec['slug']}-{column}", "name": name, "filterType": "filter_select", "type": "NATIVE_FILTER",
                "targets": [{"datasetId": dataset_ids[spec["state_filter"]], "column": {"name": column}}],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "defaultToFirstItem": False,
                                  "inverseSelection": False, "searchAllOptions": False},
                "cascadeParentIds": [], "scope": scope, "description": "",
            })
    metadata = {
        "refresh_frequency": 60,            # percenként frissül: a visszajátszás élőben látszik
        "cross_filters_enabled": True,
        "native_filter_configuration": filters,
        "timed_refresh_immune_slices": [],
        "label_colors": spec.get("label_colors", {}),
        "expanded_slices": {},
        "default_filters": "{}",
    }
    api("PUT", f"/dashboard/{dashboard_id}", json={"position_json": json.dumps(position), "json_metadata": json.dumps(metadata)})
    return dashboard_id


def main() -> None:
    wait_for_tables()
    login()
    database_id = ensure_database()
    chart_names = {title for spec in DASHBOARDS for row in spec["rows"] for (title, _, (viz, _), _, _) in row if viz != "markdown"}
    cleanup([spec["slug"] for spec in DASHBOARDS], chart_names)
    dataset_ids = create_datasets(database_id)
    for spec in DASHBOARDS:
        if spec["slug"] == "piac":
            spec["label_colors"] = {**spec.get("label_colors", {}), **state_sign_colors()}
    print(f"{len(dataset_ids)} dataset létrehozva.", flush=True)
    for spec in DASHBOARDS:
        dashboard_id = build_dashboard(spec, dataset_ids)
        print(f"Dashboard kész: {spec['title']}  ->  http://localhost:8088/superset/dashboard/{spec['slug']}/  (id={dashboard_id})", flush=True)
    print("Superset bootstrap kész.", flush=True)


if __name__ == "__main__":
    main()
