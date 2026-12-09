{{ config(
    materialized='incremental',
    unique_key='order_id',
    indexes=[{'columns': ['order_id'], 'unique': true}, {'columns': ['purchase_date']}]
) }}

-- Tény: egy rendelés. Szállítási mutatók (delivery_days, delay_days, is_late, késési sáv),
-- végösszeg BRL-ben és USD-ben, fizetés, értékelés. A késve érkező kiszállítás vagy értékelés
-- a rendelés sorát frissíti (unique_key szerinti felülírás).
with changed as (
    select order_id, changed_at, replay_day
    from {{ ref('int_order_changes') }}
    {% if is_incremental() %}
    where changed_at > (select coalesce(max(_loaded_at), '1900-01-01') from {{ this }})
    {% endif %}
),

items as (
    select
        order_id,
        count(*)                                                as n_items,
        count(distinct seller_key)                              as n_sellers,
        sum(price_brl)                                          as items_value_brl,
        sum(freight_brl)                                        as freight_value_brl,
        sum(price_usd + freight_usd)                            as total_value_usd,
        round(avg(distance_km), 1)                              as avg_distance_km,
        (array_agg(seller_key order by order_item_id))[1]       as main_seller_key,
        (array_agg(product_key order by order_item_id))[1]      as main_product_key
    from {{ ref('fact_order_item') }}
    where order_id in (select order_id from changed)
    group by 1
),

payments as (
    select
        order_id,
        sum(payment_value)                                          as payment_value_brl,
        max(payment_installments)                                   as max_installments,
        (array_agg(payment_type order by payment_value desc))[1]    as main_payment_type
    from {{ ref('stg_order_payments') }}
    where order_id in (select order_id from changed)
    group by 1
),

reviews as (
    select order_id, review_score, has_comment
    from {{ ref('stg_reviews') }}
    where invalid_reason is null
),

base as (
    select
        o.*,
        case when o.is_delivered
             then round((extract(epoch from (o.delivered_at - o.purchased_at)) / 86400.0)::numeric, 2) end as delivery_days,
        case when o.is_delivered
             then (o.delivered_at::date - o.estimated_delivery_at::date) end                                as delay_days,
        ch.changed_at,
        ch.replay_day
    from {{ ref('stg_orders') }} o
    join changed ch on ch.order_id = o.order_id
    where o.invalid_reason is null
)

select
    b.order_id,
    coalesce(cv.customer_key, '-1')                             as customer_key,
    {{ geography_key('cv.ibge_code', 'cv.state') }}             as customer_geography_key,
    cv.state                                                    as customer_state,
    b.purchase_date,
    b.order_status,
    b.purchased_at,
    b.approved_at,
    b.carrier_at,
    b.delivered_at,
    b.estimated_delivery_at,
    b.is_delivered,
    b.is_canceled,
    b.delivery_days,
    b.delay_days,
    (b.delay_days > 0)                                          as is_late,
    {{ delay_bucket('b.delay_days') }}                          as delay_bucket,
    coalesce(i.n_items, 0)                                      as n_items,
    coalesce(i.n_sellers, 0)                                    as n_sellers,
    coalesce(i.items_value_brl, 0)                              as items_value_brl,
    coalesce(i.freight_value_brl, 0)                            as freight_value_brl,
    coalesce(i.items_value_brl, 0) + coalesce(i.freight_value_brl, 0) as total_value_brl,
    coalesce(i.total_value_usd, 0)                              as total_value_usd,
    p.payment_value_brl,
    coalesce(p.main_payment_type, 'unknown')                    as main_payment_type,
    p.max_installments,
    r.review_score,
    coalesce(r.has_comment, false)                              as has_review_comment,
    i.avg_distance_km,
    case
        when i.avg_distance_km is null then null
        when i.avg_distance_km < 100 then '1 - <100 km'
        when i.avg_distance_km < 500 then '2 - 100–500 km'
        when i.avg_distance_km < 1000 then '3 - 500–1000 km'
        when i.avg_distance_km < 2000 then '4 - 1000–2000 km'
        else '5 - 2000+ km'
    end                                                         as distance_band,
    coalesce(i.main_seller_key, '-1')                           as main_seller_key,
    coalesce(i.main_product_key, '-1')                          as main_product_key,
    b.changed_at                                                as _loaded_at,
    b.replay_day                                                as _replay_day
from base b
left join {{ ref('int_customer_versions') }} cv on cv.customer_id = b.customer_id
left join items i on i.order_id = b.order_id
left join payments p on p.order_id = b.order_id
left join reviews r on r.order_id = b.order_id
