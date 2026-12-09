{{ config(
    materialized='incremental',
    unique_key='order_item_key',
    indexes=[{'columns': ['order_id']}, {'columns': ['purchase_date']}, {'columns': ['seller_key']}]
) }}

-- Tény: egy rendeléstétel. Dúsítás: USD-érték a vásárlás napi árfolyamán, vevő–eladó távolság
-- (PostGIS ST_Distance a golden koordinátákból), szállítási díj aránya.
-- Inkrementális a betöltés ideje szerint (lásd int_order_changes).
with changed as (
    select order_id, changed_at, replay_day
    from {{ ref('int_order_changes') }}
    {% if is_incremental() %}
    where changed_at > (select coalesce(max(_loaded_at), '1900-01-01') from {{ this }})
    {% endif %}
)

select
    md5(i.order_id || '|' || i.order_item_id::text)                    as order_item_key,
    i.order_id,
    i.order_item_id,
    coalesce(p.product_key, '-1')                                      as product_key,
    coalesce(s.seller_key, '-1')                                       as seller_key,
    coalesce(cv.customer_key, '-1')                                    as customer_key,
    {{ geography_key('cv.ibge_code', 'cv.state') }}                    as customer_geography_key,
    coalesce(s.geography_key, '-1')                                    as seller_geography_key,
    o.purchase_date,
    o.order_status,
    o.is_delivered,
    o.is_canceled,
    i.price                                                            as price_brl,
    i.freight_value                                                    as freight_brl,
    round(i.price / fx.usd_brl_rate, 2)                                as price_usd,
    round(i.freight_value / fx.usd_brl_rate, 2)                        as freight_usd,
    round(i.freight_value / nullif(i.price, 0), 4)                     as freight_ratio,
    round((st_distance(
        {{ geog_point('cv.lng', 'cv.lat') }},
        {{ geog_point('s.lng', 's.lat') }}
    ) / 1000.0)::numeric, 1)                                           as distance_km,
    ch.changed_at                                                      as _loaded_at,
    ch.replay_day                                                      as _replay_day
from {{ ref('stg_order_items') }} i
join changed ch on ch.order_id = i.order_id
join {{ ref('stg_orders') }} o on o.order_id = i.order_id and o.invalid_reason is null
left join {{ ref('int_customer_versions') }} cv on cv.customer_id = o.customer_id
left join {{ ref('dim_seller') }} s on s.seller_id = i.seller_id
left join {{ ref('dim_product') }} p on p.product_id = i.product_id
left join {{ ref('int_fx_daily') }} fx on fx.date_day = o.purchase_date
where i.invalid_reason is null
