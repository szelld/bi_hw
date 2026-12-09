"""Integrációs tesztek a futó adattárházon: idempotencia, entitásfeloldás, dúsítás, csillagséma.

Futtatás (a repó pipeline mappájából, futó stack mellett):  uv run pytest -m integration
"""
from datetime import date

import pytest
from sqlalchemy import text

from mercado_lens import analytics, cities, loading, replay, resources

pytestmark = pytest.mark.integration

TEST_SCHEMA = "test_raw"
DAYS = [date(2017, 11, 23), date(2017, 11, 24), date(2017, 11, 25)]


def _checksums(conn) -> dict[str, tuple[int, str]]:
    """Táblánként sorszám és tartalmi ellenőrzőösszeg (a betöltési időbélyegek nélkül)."""
    result = {}
    for table, keys in replay.PRIMARY_KEYS.items():
        columns = ", ".join(f"coalesce({c}, '∅')" for c in replay.COLUMNS[table])
        order = ", ".join(keys)
        row = conn.execute(
            text(
                f"""select count(*), coalesce(md5(string_agg(md5(concat_ws('|', {columns})), '' order by {order})), '')
                    from {TEST_SCHEMA}.{table}"""
            )
        ).one()
        result[table] = (row[0], row[1])
    return result


def _load(day: date) -> None:
    with resources.engine().connect() as conn:
        tables = replay.slice_events(conn, day, day)
    loading.merge_tables(tables, replay.PRIMARY_KEYS, replay.COLUMNS, replay_day=day, dataset=TEST_SCHEMA, pipeline_name="it")


@pytest.fixture(scope="module")
def loaded_days(dwh):
    if resources.scalar("select to_regclass('source.orders')") is None:
        pytest.skip("A source séma még nincs betöltve (init_job)")
    with dwh.begin() as conn:
        conn.execute(text(f"drop schema if exists {TEST_SCHEMA} cascade"))
        conn.execute(text(f"drop schema if exists {TEST_SCHEMA}_staging cascade"))
    # a dlt helyi állapotát is töröljük: egy megszakított futás után különben létezőnek hinné a táblákat
    loading._pipeline("it", TEST_SCHEMA).drop()
    for day in DAYS:
        _load(day)
    with dwh.connect() as conn:
        first = _checksums(conn)
    yield first
    with dwh.begin() as conn:
        conn.execute(text(f"drop schema if exists {TEST_SCHEMA} cascade"))
        conn.execute(text(f"drop schema if exists {TEST_SCHEMA}_staging cascade"))


def test_three_days_load_rows(loaded_days):
    assert loaded_days["orders"][0] > 1000  # a Black Friday (2017-11-24) is benne van
    assert loaded_days["order_items"][0] > 1000
    assert loaded_days["order_reviews"][0] > 0


def test_rerunning_a_day_is_idempotent(dwh, loaded_days):
    """Ugyanazt a napot kétszer futtatva azonos sorszámok és ellenőrzőösszegek."""
    _load(DAYS[-1])
    _load(DAYS[-1])
    with dwh.connect() as conn:
        assert _checksums(conn) == loaded_days


def test_rerunning_an_older_day_only_rolls_those_orders_back(dwh, loaded_days):
    """Egy korábbi nap újrafuttatása nem duplikál: a sorszám nem változik."""
    _load(DAYS[0])
    with dwh.connect() as conn:
        after = _checksums(conn)
    assert {t: n for t, (n, _) in after.items()} == {t: n for t, (n, _) in loaded_days.items()}
    for day in DAYS[1:]:  # a rákövetkező napok újra a végállapotot adják
        _load(day)
    with dwh.connect() as conn:
        assert _checksums(conn) == loaded_days


def test_late_arriving_delivery_updates_the_same_order(dwh, loaded_days):
    """Késve érkező adat: a rendelés első nap még nincs kiszállítva, később ugyanaz a sor frissül."""
    with dwh.connect() as conn:
        order_id, delivered = conn.execute(
            text(
                """select order_id, left(order_delivered_customer_date, 10) from source.orders
                   where left(order_purchase_timestamp, 10) = '2017-11-24' and order_status = 'delivered'
                     and order_delivered_customer_date is not null
                   order by order_id limit 1"""
            )
        ).one()
        before = conn.execute(
            text(f"select order_status, order_delivered_customer_date from {TEST_SCHEMA}.orders where order_id = :o"), {"o": order_id}
        ).one()
    assert before.order_delivered_customer_date is None and before.order_status != "delivered"
    _load(date.fromisoformat(delivered))
    with dwh.connect() as conn:
        after = conn.execute(
            text(f"select count(*), max(order_status), max(order_delivered_customer_date) from {TEST_SCHEMA}.orders where order_id = :o"),
            {"o": order_id},
        ).one()
    assert after[0] == 1 and after[1] == "delivered" and after[2] is not None


# ---------------------------------------------------------------- a kész adattárház


@pytest.mark.parametrize("name", ["São Paulo", "Santa Bárbara d'Oeste", "  MOGI-GUAÇU ", "Ji-Paraná", "Embu das Artes"])
def test_sql_and_python_normalization_agree(dwh, name):
    assert resources.scalar("select public.normalize_city(:n)", n=name) == cities.normalize_city(name)


def test_black_friday_in_dim_date_matches_python(replay_day):
    df = resources.read_sql("select date_day from mart.dim_date where is_black_friday order by 1")
    assert [d for d in df["date_day"]] == [analytics.black_friday(y) for y in (2016, 2017, 2018)]


def test_weekend_fx_rate_is_forward_filled(replay_day):
    df = resources.read_sql(
        """select d.date_day, d.usd_brl_rate, d.is_imputed, d.rate_source_date,
                  lag(d.usd_brl_rate) over (order by d.date_day) as previous_rate
           from intermediate.int_fx_daily d where d.date_day >= '2016-09-01' order by 1"""
    )
    weekend = df[df["date_day"].map(lambda d: d.weekday() >= 5)]
    assert len(weekend) > 0 and weekend["is_imputed"].all()
    assert (weekend["usd_brl_rate"] == weekend["previous_rate"]).all()
    assert (df["rate_source_date"] <= df["date_day"]).all()  # sosem a jövőből
    assert df["usd_brl_rate"].between(1.5, 8).all()


def test_no_future_data_in_marts(replay_day):
    assert resources.scalar("select max(purchase_date) from mart.fact_order") <= replay_day
    assert resources.scalar("select max(date_day) from mart.mart_kpi_daily") == replay_day
    assert resources.scalar("select max(rate_date) from staging.stg_fx") <= replay_day


def test_one_valid_review_per_order_and_duplicates_quarantined(replay_day):
    assert resources.scalar("select count(*) - count(distinct order_id) from mart.fact_review") == 0
    quarantined = resources.scalar(
        "select count(*) from quarantine.quarantine_rows where source_table = 'order_reviews' and invalid_reason = 'duplicate_review_id'"
    )
    if replay_day >= date(2018, 1, 1):
        assert quarantined > 0


def test_distance_is_computed_with_postgis(replay_day):
    row = resources.read_sql(
        "select avg(distance_km) as avg_km, max(distance_km) as max_km, avg((distance_km is null)::int) as missing from mart.fact_order_item"
    ).iloc[0]
    assert 300 < row.avg_km < 900          # Brazília méretéhez illő átlag
    assert row.max_km < 4500               # az ország legnagyobb kiterjedése ~4300 km
    assert row.missing < 0.02


def test_scd2_versions_are_consistent(replay_day):
    overlaps = resources.scalar(
        """select count(*) from mart.dim_customer a join mart.dim_customer b
             on a.customer_unique_id = b.customer_unique_id and a.version < b.version
            and (a.valid_to is null or a.valid_to > b.valid_from)"""
    )
    assert overlaps == 0
    current = resources.scalar(
        "select count(*) from (select customer_unique_id from mart.dim_customer where is_current and customer_key <> '-1' group by 1 having count(*) <> 1) t"
    )
    assert current == 0


def test_old_order_keeps_old_address(replay_day):
    """SCD2: ha a vevő elköltözött, a régi rendelés a régi lakóhelyre mutat."""
    moved = resources.read_sql(
        """select o.order_id, c.zip_prefix as dim_zip, sc.zip_prefix as source_zip
           from mart.fact_order o
           join mart.dim_customer c on c.customer_key = o.customer_key
           join staging.stg_orders so on so.order_id = o.order_id
           join staging.stg_customers sc on sc.customer_id = so.customer_id
           where c.customer_unique_id in (select customer_unique_id from mart.dim_customer where version > 1)"""
    )
    if moved.empty:
        pytest.skip("Még nincs elköltözött vevő a betöltött időszakban")
    assert (moved["dim_zip"] == moved["source_zip"]).all()


def test_entity_resolution_coverage(replay_day):
    share = resources.scalar(
        "select sum(n_rows) filter (where ibge_code is not null)::float / sum(n_rows) from intermediate.int_city_resolved"
    )
    assert share > 0.99
    overrides = resources.scalar("select count(*) from intermediate.int_city_resolved where match_method = 'override'")
    assert overrides >= 10


def test_facts_reference_existing_dimensions(replay_day):
    for column, dim, key in (
        ("customer_key", "dim_customer", "customer_key"),
        ("seller_key", "dim_seller", "seller_key"),
        ("product_key", "dim_product", "product_key"),
        ("customer_geography_key", "dim_geography", "geography_key"),
    ):
        orphans = resources.scalar(
            f"select count(*) from mart.fact_order_item f left join mart.{dim} d on d.{key} = f.{column} where d.{key} is null"
        )
        assert orphans == 0, f"{column}: {orphans} árva sor"


def test_elasticsearch_matches_fact_review(replay_day):
    es = resources.elasticsearch()
    es.indices.refresh(index="reviews")
    assert es.count(index="reviews")["count"] == resources.scalar("select count(*) from mart.fact_review")


def test_index_phrases_match_extraction(replay_day):
    """Az indexben tárolt kifejezések megegyeznek azzal, amit a szabályok a szövegből kinyernek."""
    from mercado_lens import review_text

    es = resources.elasticsearch()
    hits = es.search(index="reviews", size=50, query={"bool": {"filter": [{"term": {"has_comment": True}}]}})["hits"]["hits"]
    assert hits
    for hit in hits:
        source = hit["_source"]
        expected = review_text.extract_phrases(source.get("comment_message"))
        stored = source.get("phrases", [])
        assert (stored if isinstance(stored, list) else [stored]) == expected


def test_negative_reviews_are_about_missing_deliveries(replay_day):
    """A negatív értékelések legjellemzőbb kifejezése a meg nem kapott rendelés – tagadással együtt."""
    es = resources.elasticsearch()
    background = {"term": {"has_comment": True}}
    result = es.search(
        index="reviews", size=0, query={"bool": {"filter": [{"range": {"review_score": {"lte": 2}}}, background]}},
        aggs={"t": {"significant_terms": {"field": "phrases", "size": 30, "min_doc_count": 15, "background_filter": background}}},
    )
    phrases = [b["key"] for b in result["aggregations"]["t"]["buckets"]]
    assert phrases[0] == "não recebi"
    assert "não foi entregue" in phrases
    # a tagadás nélküli csonkok nem jelenhetnek meg panaszként
    assert not {"recebi o produto", "foi entregue", "entregue"} & set(phrases)


def test_hungarian_phrases_come_from_the_dictionary(replay_day):
    from mercado_lens import review_text

    dictionary = review_text.load_phrases_hu()
    es = resources.elasticsearch()
    top = es.search(index="reviews", size=0, aggs={"t": {"terms": {"field": "phrases_hu", "size": 1000}}})
    found = {b["key"] for b in top["aggregations"]["t"]["buckets"]}
    if not dictionary:
        assert not found  # még nincs fordítás: a magyar mező üres
        pytest.skip("A DeepL-szótár még üres (scripts/translate_phrases.py)")
    assert found and found <= set(dictionary.values())
