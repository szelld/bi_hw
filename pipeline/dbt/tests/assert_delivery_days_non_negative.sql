-- A szállítási idő nem lehet negatív (a kiszállítás nem előzheti meg a vásárlást).
select order_id, purchased_at, delivered_at, delivery_days
from {{ ref('fact_order') }}
where delivery_days < 0
