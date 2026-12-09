-- Egyeztetés: a rendelés végösszege megegyezik a tételek árának és szállítási díjának összegével (±0,01).
with items as (
    select order_id, sum(price_brl + freight_brl) as items_total
    from {{ ref('fact_order_item') }}
    group by 1
)

select o.order_id, o.total_value_brl, coalesce(i.items_total, 0) as items_total
from {{ ref('fact_order') }} o
left join items i on i.order_id = o.order_id
where abs(o.total_value_brl - coalesce(i.items_total, 0)) > 0.01
