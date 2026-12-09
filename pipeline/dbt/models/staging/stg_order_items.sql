-- Rendeléstételek: összegek numeric(12,2)-re, érvényességi szabályok.
with typed as (
    select
        order_id,
        order_item_id::int                as order_item_id,
        product_id,
        seller_id,
        shipping_limit_date::timestamp    as shipping_limit_at,
        price::numeric(12, 2)             as price,
        freight_value::numeric(12, 2)     as freight_value,
        _loaded_at,
        _replay_day
    from {{ source('raw', 'order_items') }}
)

select
    *,
    case
        when order_id is null or order_item_id is null then 'missing_key'
        when price is null or price <= 0 then 'non_positive_price'
        when freight_value < 0 then 'negative_freight'
        when seller_id is null or product_id is null then 'missing_seller_or_product'
    end as invalid_reason
from typed
