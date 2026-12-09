"""As-of szeletelés: a statikus Olist adatból napi "érkező" eseményeket állít elő.

Egy rendelés három, különböző napon történő esemény (vásárlás, státuszváltás, értékelés).
A D napra futó szelet a D-n történt eseményeket adja vissza úgy, ahogy a rendszer D végén
láthatta volna őket: a D utáni időbélyegek NULL-ok, a státusz ezekből számolódik.
A tartományos futás [start, end] végállapota megegyezik a napok egyenkénti futtatásáéval.
"""
from __future__ import annotations

from datetime import date, timedelta

from sqlalchemy import text

# Az as-of maszkolt időbélyegek, időrendben. Az ígért dátum már vásárláskor ismert, nem maszkoljuk.
MASKED_TIMESTAMPS = (
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
)

# raw tábla -> elsődleges kulcs (a dlt merge ezen írja felül a sort: idempotens)
PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
    "order_reviews": ("review_id", "order_id"),
    "customers": ("customer_id",),
    "leads": ("mql_id",),
    "closed_deals": ("mql_id",),
}

COLUMNS: dict[str, tuple[str, ...]] = {
    "orders": (
        "order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
        "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date",
    ),
    "order_items": (
        "order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value",
    ),
    "order_payments": ("order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"),
    "order_reviews": (
        "review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
        "review_creation_date", "review_answer_timestamp",
    ),
    "customers": (
        "customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state",
    ),
    "leads": ("mql_id", "first_contact_date", "landing_page_id", "origin"),
    "closed_deals": (
        "mql_id", "seller_id", "sdr_id", "sr_id", "won_date", "business_segment", "lead_type",
        "lead_behaviour_profile", "has_company", "has_gtin", "average_stock", "business_type",
        "declared_product_catalog_size", "declared_monthly_revenue",
    ),
}


def day_cutoff(as_of: date) -> str:
    """A D nap utáni első pillanat ISO-szövegként; az ennél kisebb időbélyegek 'láthatók' D végén."""
    return (as_of + timedelta(days=1)).isoformat()


def mask_order_as_of(order: dict, as_of: date) -> dict:
    """A rendelés sora úgy, ahogy `as_of` nap végén látszott.

    - a jövőbeli időbélyegek None-ra állnak;
    - ha semmit nem kellett maszkolni, a végső státusz érvényes (pl. delivered, canceled);
    - különben a státusz a látható időbélyegekből következik.
    """
    cutoff = day_cutoff(as_of)
    masked = dict(order)
    hidden = False
    for column in MASKED_TIMESTAMPS:
        value = masked.get(column)
        if value and value >= cutoff:
            masked[column] = None
            hidden = True
    if hidden:
        if masked.get("order_delivered_carrier_date"):
            masked["order_status"] = "shipped"
        elif masked.get("order_approved_at"):
            masked["order_status"] = "approved"
        else:
            masked["order_status"] = "created"
    return masked


_ORDERS_SQL = """
select {cols} from source.orders o
where o.order_purchase_timestamp < :end_excl
  and (   (o.order_purchase_timestamp          >= :start and o.order_purchase_timestamp          < :end_excl)
       or (o.order_approved_at                 >= :start and o.order_approved_at                 < :end_excl)
       or (o.order_delivered_carrier_date      >= :start and o.order_delivered_carrier_date      < :end_excl)
       or (o.order_delivered_customer_date     >= :start and o.order_delivered_customer_date     < :end_excl))
"""

_BY_PURCHASE_SQL = """
select {cols} from source.{table} t
join source.orders o on o.{join_col} = t.{join_col}
where o.order_purchase_timestamp >= :start and o.order_purchase_timestamp < :end_excl
"""

_REVIEWS_SQL = """
select {cols} from source.order_reviews t
join source.orders o on o.order_id = t.order_id
where t.review_answer_timestamp >= :start and t.review_answer_timestamp < :end_excl
  and o.order_purchase_timestamp < :end_excl
"""

_LEADS_SQL = "select {cols} from source.leads t where t.first_contact_date >= :start and t.first_contact_date < :end_excl"
_DEALS_SQL = "select {cols} from source.closed_deals t where t.won_date >= :start and t.won_date < :end_excl"


def _cols(table: str, alias: str) -> str:
    return ", ".join(f"{alias}.{c}" for c in COLUMNS[table])


def _fetch(conn, sql: str, params: dict) -> list[dict]:
    return [dict(row) for row in conn.execute(text(sql), params).mappings()]


def slice_events(conn, start: date, end: date) -> dict[str, list[dict]]:
    """A [start, end] napok eseményei a `source` sémából, `end` nap végi állapot szerint."""
    params = {"start": start.isoformat(), "end_excl": day_cutoff(end)}
    orders = _fetch(conn, _ORDERS_SQL.format(cols=_cols("orders", "o")), params)
    return {
        "orders": [mask_order_as_of(o, end) for o in orders],
        "order_items": _fetch(
            conn, _BY_PURCHASE_SQL.format(cols=_cols("order_items", "t"), table="order_items", join_col="order_id"), params
        ),
        "order_payments": _fetch(
            conn,
            _BY_PURCHASE_SQL.format(cols=_cols("order_payments", "t"), table="order_payments", join_col="order_id"),
            params,
        ),
        "customers": _fetch(
            conn, _BY_PURCHASE_SQL.format(cols=_cols("customers", "t"), table="customers", join_col="customer_id"), params
        ),
        "order_reviews": _fetch(conn, _REVIEWS_SQL.format(cols=_cols("order_reviews", "t")), params),
        "leads": _fetch(conn, _LEADS_SQL.format(cols=_cols("leads", "t")), params),
        "closed_deals": _fetch(conn, _DEALS_SQL.format(cols=_cols("closed_deals", "t")), params),
    }
