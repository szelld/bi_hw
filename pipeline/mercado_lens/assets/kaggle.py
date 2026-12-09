"""1. ETL job – Kaggle-forrás (szimulált operatív rendszer) és a napi esemény-szelet."""
import csv
import io
import time
import zipfile
from datetime import timedelta

import requests
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    AssetSpec,
    BackfillPolicy,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    Output,
    RetryPolicy,
    asset,
    multi_asset,
)

from .. import config as settings
from .. import loading, replay, resources
from ..checks import gx
from ..partitions import daily_partitions, partition_bounds

KAGGLE_DATASETS = {
    "brazilian-ecommerce": "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce",
    "marketing-funnel-olist": "https://www.kaggle.com/api/v1/datasets/download/olistbr/marketing-funnel-olist",
}

# CSV-fájl -> tábla a `source` sémában
SOURCE_TABLES = {
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_customers_dataset.csv": "customers",
    "olist_sellers_dataset.csv": "sellers",
    "olist_products_dataset.csv": "products",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "category_translation",
    "olist_marketing_qualified_leads_dataset.csv": "leads",
    "olist_closed_deals_dataset.csv": "closed_deals",
}

# Nem napi események: ezek egyben kerülnek a raw rétegbe.
REFERENCE_TABLES = ("products", "sellers", "category_translation", "geolocation")

retry = RetryPolicy(max_retries=3, delay=10)


def download_kaggle(name: str):
    """Letölti (bejelentkezés nélkül) és a data/kaggle mappába cache-eli a zipet."""
    settings.KAGGLE_DIR.mkdir(parents=True, exist_ok=True)
    target = settings.KAGGLE_DIR / f"{name}.zip"
    if not target.exists() or not zipfile.is_zipfile(target):
        if settings.OFFLINE:
            raise Failure(f"OFFLINE=1, de hiányzik a cache-elt Kaggle-csomag: {target}")
        with requests.get(KAGGLE_DATASETS[name], stream=True, timeout=120, headers={"User-Agent": "bi-pipeline"}) as resp:
            resp.raise_for_status()
            partial = target.with_suffix(".part")
            with open(partial, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=1 << 20):
                    fh.write(chunk)
            partial.replace(target)
    return target


def _load_csv(conn, table: str, raw_bytes: bytes) -> int:
    """Egy CSV változatlan (csupa szöveges oszlopú) betöltése COPY-val."""
    content = raw_bytes.decode("utf-8-sig")
    header = next(csv.reader(io.StringIO(content)))
    columns = [h.strip().strip('"') for h in header]
    cursor = conn.cursor()
    cursor.execute(f"drop table if exists source.{table}")
    cursor.execute(f"create table source.{table} ({', '.join(f'{c} text' for c in columns)})")
    cursor.copy_expert(f"copy source.{table} from stdin with (format csv, header true)", io.StringIO(content))
    cursor.execute(f"select count(*) from source.{table}")
    return cursor.fetchone()[0]


def raw_key(table: str) -> AssetKey:
    """A raw réteg egy táblájának asset-kulcsa (megegyezik a dbt-forrás kulcsával)."""
    return AssetKey(["raw", table])


@asset(group_name="ingest_init", retry_policy=retry, description="Kaggle-csomagok letöltése és betöltése a `source` sémába (szimulált operatív adatbázis).")
def olist_source(context) -> Output[None]:
    counts: dict[str, int] = {}
    raw = resources.engine().raw_connection()
    try:
        for dataset in KAGGLE_DATASETS:
            path = download_kaggle(dataset)
            with zipfile.ZipFile(path) as archive:
                names = set(archive.namelist())
                for filename, table in SOURCE_TABLES.items():
                    if filename in names:
                        counts[table] = _load_csv(raw, table, archive.read(filename))
        missing = set(SOURCE_TABLES.values()) - set(counts)
        if missing:
            raise Failure(f"Hiányzó fájlok a Kaggle-csomagokból: {sorted(missing)}")
        cursor = raw.cursor()
        # a napi szeletelés ezeken az oszlopokon szűr
        cursor.execute("create index on source.orders (order_purchase_timestamp)")
        cursor.execute("create index on source.orders (order_id)")
        cursor.execute("create index on source.orders (customer_id)")
        cursor.execute("create index on source.order_items (order_id)")
        cursor.execute("create index on source.order_payments (order_id)")
        cursor.execute("create index on source.order_reviews (review_answer_timestamp)")
        cursor.execute("create index on source.customers (customer_id)")
        cursor.execute("analyze")
        raw.commit()
    finally:
        raw.close()
    context.log.info(f"source sorok: {counts}")
    return Output(None, metadata={"táblák": len(counts), "sorok": MetadataValue.json(counts)})


@multi_asset(
    specs=[
        AssetSpec(raw_key(t), deps=[olist_source], group_name="ingest_init",
                  description="Referenciatábla, egyben a raw rétegbe (nem napi esemény).")
        for t in REFERENCE_TABLES
    ],
    check_specs=[AssetCheckSpec("gx_geolocation", asset=raw_key("geolocation"), blocking=True)],
)
def olist_reference(context):
    df = resources.read_sql(
        """select geolocation_zip_code_prefix,
                  geolocation_lat::double precision as geolocation_lat,
                  geolocation_lng::double precision as geolocation_lng
           from source.geolocation"""
    )
    result = gx.geolocation_suite(df)
    gx.persist([result], context.run_id, None)
    yield AssetCheckResult(
        asset_key=raw_key("geolocation"),
        check_name="gx_geolocation",
        passed=result.success,
        severity=AssetCheckSeverity.ERROR,
        metadata={"összegzés": result.summary()},
    )
    if not result.success:
        raise Failure(f"A földrajzi tábla nem ment át az ellenőrzésen: {result.summary()}")

    counts = {}
    with resources.engine().begin() as conn:
        for table in REFERENCE_TABLES:
            conn.exec_driver_sql(f"drop table if exists {settings.RAW_SCHEMA}.{table} cascade")
            conn.exec_driver_sql(
                f"create table {settings.RAW_SCHEMA}.{table} as select *, now() as _loaded_at from source.{table}"
            )
            counts[table] = conn.exec_driver_sql(f"select count(*) from {settings.RAW_SCHEMA}.{table}").scalar()
    for table in REFERENCE_TABLES:
        yield MaterializeResult(asset_key=raw_key(table), metadata={"sorok": counts[table]})


class DailyEventsConfig(Config):
    inject_fault: bool = False  # bemutatóhoz: szándékosan hibás adag (a GX-kapunak meg kell fognia)


def _weekday_history(conn, day, weeks: int = 8) -> list[int]:
    """A megelőző `weeks` hét azonos hétköznapjainak rendelésszáma a raw rétegből."""
    days = [day - timedelta(weeks=i) for i in range(1, weeks + 1)]
    rows = conn.exec_driver_sql(
        f"""select left(order_purchase_timestamp, 10) as d, count(*) from {settings.RAW_SCHEMA}.orders
            where left(order_purchase_timestamp, 10) = any(%s) group by 1""",
        ([d.isoformat() for d in days],),
    ).fetchall()
    found = {r[0]: r[1] for r in rows}
    oldest_loaded = conn.exec_driver_sql(
        f"select min(left(order_purchase_timestamp, 10)) from {settings.RAW_SCHEMA}.orders"
    ).scalar()
    # csak a már betöltött időszak napjai számítanak előzménynek (ott a 0 is valódi megfigyelés)
    return [found.get(d.isoformat(), 0) for d in days if oldest_loaded and d.isoformat() >= oldest_loaded]


DAILY_TABLES = (*replay.PRIMARY_KEYS, "replay_state")
GX_CHECKS = {
    "gx_orders": "orders",
    "gx_order_items": "order_items",
    "gx_order_payments": "order_payments",
    "gx_order_reviews": "order_reviews",
}


@multi_asset(
    specs=[
        AssetSpec(raw_key(t), deps=[olist_source], group_name="ingest_daily",
                  description="A nap eseményei as-of állapotban, GX-kapun át, dlt merge-dzsel a raw rétegbe.")
        for t in DAILY_TABLES
    ],
    partitions_def=daily_partitions,
    backfill_policy=BackfillPolicy.single_run(),
    check_specs=[
        *[AssetCheckSpec(name, asset=raw_key(table), blocking=True) for name, table in GX_CHECKS.items()],
        AssetCheckSpec("gx_order_volume", asset=raw_key("orders")),
    ],
)
def olist_daily_events(context, config: DailyEventsConfig):
    start, end = partition_bounds(context)
    started = time.monotonic()
    with resources.engine().connect() as conn:
        tables = replay.slice_events(conn, start, end)

    if config.inject_fault:
        context.log.warning("inject_fault=True: az értékelések pontszámát és az árakat szándékosan elrontjuk")
        for row in tables["order_reviews"]:
            row["review_score"] = "9"
        for row in tables["order_items"]:
            row["price"] = "-1.00"

    results = [
        gx.orders_suite(tables["orders"], replay.COLUMNS["orders"]),
        gx.order_items_suite(tables["order_items"], replay.COLUMNS["order_items"]),
        gx.payments_suite(tables["order_payments"], replay.COLUMNS["order_payments"]),
        gx.reviews_suite(tables["order_reviews"], replay.COLUMNS["order_reviews"]),
    ]
    volume = None
    if start == end and resources.scalar("select to_regclass(:t) is not null", t=f"{settings.RAW_SCHEMA}.orders"):
        cutoff = replay.day_cutoff(end)
        purchased_today = sum(1 for o in tables["orders"] if start.isoformat() <= o["order_purchase_timestamp"] < cutoff)
        with resources.engine().connect() as conn:
            volume = gx.order_volume_suite(purchased_today, _weekday_history(conn, end))
    gx.persist(results + ([volume] if volume else []), context.run_id, end)

    for (name, table), result in zip(GX_CHECKS.items(), results):
        yield AssetCheckResult(
            asset_key=raw_key(table),
            check_name=name,
            passed=result.success,
            severity=AssetCheckSeverity.ERROR,
            metadata={"összegzés": result.summary(), "sorok": len(tables[result.suite])},
        )
    yield AssetCheckResult(
        asset_key=raw_key("orders"),
        check_name="gx_order_volume",
        passed=volume.success if volume else True,
        severity=AssetCheckSeverity.WARN,
        metadata={"összegzés": volume.summary() if volume else "nincs elég előzmény / tartományos futás: kihagyva"},
    )

    blocking_failures = [r for r in results if not r.success]
    if blocking_failures:
        raise Failure(
            description="A beérkező adag nem ment át a Great Expectations kapun; semmi nem került a raw rétegbe.",
            metadata={r.suite: r.summary() for r in blocking_failures},
        )

    counts = loading.merge_tables(tables, replay.PRIMARY_KEYS, replay.COLUMNS, replay_day=end)
    # a visszajátszás "mai napja": ezt olvassák a dátumfüggő dbt modellek (naptár, KPI-k, RFM)
    with resources.engine().begin() as conn:
        conn.exec_driver_sql(
            f"create table if not exists {settings.RAW_SCHEMA}.replay_state (replay_day date not null, updated_at timestamptz not null)"
        )
        conn.exec_driver_sql(f"delete from {settings.RAW_SCHEMA}.replay_state")
        conn.exec_driver_sql(f"insert into {settings.RAW_SCHEMA}.replay_state values (%s, now())", (end,))
    counts["replay_state"] = 1
    duration = round(time.monotonic() - started, 1)
    for table in DAILY_TABLES:
        yield MaterializeResult(
            asset_key=raw_key(table),
            metadata={"nap(ok)": f"{start} – {end}", "sorok az adagban": counts[table], "futásidő (s)": duration},
        )
