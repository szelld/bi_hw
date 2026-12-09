"""6. ETL job – az értékelésszövegek indexelése Elasticsearch-be.

A teljes szöveg portugál elemzővel kereshető; mellette minden dokumentum megkapja a 2–3 szavas
kifejezéseit portugálul (`phrases`) és – a DeepL-lel készült szótár alapján – magyarul
(`phrases_hu`). Ezekre épülnek a Kibana kifejezésfelhői és a panaszelemzés.
"""
import time
from datetime import date

from dagster import AssetKey, BackfillPolicy, MetadataValue, Output, asset
from elasticsearch import helpers

from .. import config as settings
from .. import resources, review_text
from ..partitions import daily_partitions, partition_bounds

# A kifejezés-szabályok és a magyar szótár ujjlenyomata: ha változik, az index újraépül az
# adattárházból (lásd ensure_index), nem kell a visszajátszást megismételni.
TEXT_VERSION = review_text.text_version()

INDEX_BODY = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0},
    "mappings": {
        "_meta": {"text_version": TEXT_VERSION},
        "properties": {
            "review_id": {"type": "keyword"},
            "order_id": {"type": "keyword"},
            "review_score": {"type": "integer"},
            "review_date": {"type": "date"},
            "purchase_date": {"type": "date"},
            "comment_title": {
                "type": "text",
                "analyzer": "portuguese",
                "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
            },
            "comment_message": {
                "type": "text",
                "analyzer": "portuguese",  # szótövezés + stopszavak a kereséshez
                "fields": {"keyword": {"type": "keyword", "ignore_above": 512}},
            },
            # 2–3 szavas kifejezések (review_text.extract_phrases) és magyar fordításuk
            "phrases": {"type": "keyword"},
            "phrases_hu": {"type": "keyword"},
            "has_comment": {"type": "boolean"},
            "customer_state": {"type": "keyword"},
            "customer_city": {"type": "keyword"},
            "region": {"type": "keyword"},
            "category": {"type": "keyword"},
            "seller_id": {"type": "keyword"},
            "is_delivered": {"type": "boolean"},
            "is_late": {"type": "boolean"},
            "delay_days": {"type": "integer"},
            "delay_bucket": {"type": "keyword"},
            "distance_km": {"type": "float"},
            "replay_day": {"type": "date"},
        }
    },
}

_REVIEWS_SQL = """
select
    r.review_id, r.order_id, r.review_score, r.review_date, r.purchase_date,
    r.comment_title, r.comment_message, r.has_comment,
    r.customer_state, g.city_name as customer_city, g.region,
    p.category_en as category, s.seller_id,
    r.is_delivered, r.is_late, r.delay_days, r.delay_bucket,
    r.avg_distance_km as distance_km, r._replay_day as replay_day
from mart.fact_review r
left join mart.dim_geography g on g.geography_key = r.customer_geography_key
left join mart.dim_product p on p.product_key = r.main_product_key
left join mart.dim_seller s on s.seller_key = r.main_seller_key
where r._replay_day between :start and :end
"""


def ensure_index(es) -> bool:
    """Létrehozza az indexet. Ha a kifejezés-szabályok vagy a szótár változott, a régi indexet
    eldobja és újat hoz létre; ilyenkor igazat ad vissza, és a hívónak mindent újra kell indexelnie."""
    index = settings.REVIEWS_INDEX
    if not es.indices.exists(index=index):
        es.indices.create(index=index, **INDEX_BODY)
        return False
    meta = es.indices.get_mapping(index=index)[index]["mappings"].get("_meta") or {}
    if meta.get("text_version") == TEXT_VERSION:
        return False
    es.indices.delete(index=index)
    es.indices.create(index=index, **INDEX_BODY)
    return True


def to_document(row: dict) -> dict:
    """Egy fact_review sor -> Elasticsearch-dokumentum (a NULL mezők kimaradnak)."""
    doc = {}
    for key, value in row.items():
        if value is None or value != value:  # None vagy NaN
            continue
        if hasattr(value, "isoformat"):
            value = value.isoformat()
        elif hasattr(value, "item"):
            value = value.item()
        doc[key] = value
    for key in ("delay_days",):
        if key in doc:
            doc[key] = int(doc[key])
    phrases = review_text.extract_phrases(doc.get("comment_message"))
    if phrases:
        doc["phrases"] = phrases
        translated = review_text.translate_phrases(phrases)
        if translated:
            doc["phrases_hu"] = translated
    return doc


def index_reviews(es, start: date, end: date) -> int:
    """A [start, end] napokon új vagy változott értékelések indexelése; a dokumentum-azonosító az
    order_id, így az újrafuttatás felülír. Ha az index újraépült, minden értékelés bekerül."""
    if ensure_index(es):
        start = date(1900, 1, 1)
    df = resources.read_sql(_REVIEWS_SQL, start=start, end=end)
    actions = (
        {"_op_type": "index", "_index": settings.REVIEWS_INDEX, "_id": row["order_id"], "_source": to_document(row)}
        for row in df.to_dict("records")
    )
    indexed, _ = helpers.bulk(es, actions, chunk_size=2000, raise_on_error=True, request_timeout=300)
    es.indices.refresh(index=settings.REVIEWS_INDEX)
    return indexed


@asset(
    partitions_def=daily_partitions,
    backfill_policy=BackfillPolicy.single_run(),
    group_name="search",
    deps=[AssetKey("fact_review")],
    description="A napon új vagy változott értékelések indexelése. Dokumentum-azonosító: order_id (rendelésenként egy érvényes értékelés), így az újrafuttatás és a felülírt értékelés is ugyanazt a dokumentumot írja felül.",
)
def reviews_search_index(context) -> Output[None]:
    start, end = partition_bounds(context)
    es = resources.elasticsearch()
    indexed = index_reviews(es, start, end)
    total = es.count(index=settings.REVIEWS_INDEX)["count"]

    # A nap(ok) feldolgozása itt ér véget: ezt a naplót figyeli a visszajátszó szenzor,
    # ebből számol a teljesítményteszt és az adatminőség-dashboard.
    stats = context.instance.get_run_stats(context.run_id)
    duration = time.time() - stats.start_time if stats.start_time else None
    resources.execute(
        """insert into dq.replay_log (run_id, replay_day_start, replay_day_end, days, duration_seconds, indexed_reviews)
           values (:run_id, :start, :end, :days, :duration, :indexed)""",
        run_id=context.run_id, start=start, end=end, days=(end - start).days + 1, duration=duration, indexed=indexed,
    )
    metadata = {"indexelt értékelések": indexed, "dokumentumok az indexben": total}
    if duration is not None:
        metadata["futásidő a futás kezdetétől (s)"] = MetadataValue.float(round(duration, 1))
    return Output(None, metadata=metadata)
