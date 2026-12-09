-- Rendelések: típuskonverzió, kiszállítási/lemondási jelzők, érvényességi szabályok.
with typed as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp::timestamp        as purchased_at,
        order_approved_at::timestamp               as approved_at,
        order_delivered_carrier_date::timestamp    as carrier_at,
        order_delivered_customer_date::timestamp   as delivered_at,
        order_estimated_delivery_date::timestamp   as estimated_delivery_at,
        _loaded_at,
        _replay_day
    from {{ source('raw', 'orders') }}
)

select
    *,
    purchased_at::date as purchase_date,
    -- hiányzó kiszállítási dátum: a rendelés nem számít kiszállítottnak, késés nem számolódik rá
    (order_status = 'delivered' and delivered_at is not null) as is_delivered,
    (order_status in ('canceled', 'unavailable'))             as is_canceled,
    case
        when order_id is null then 'missing_order_id'
        when customer_id is null then 'missing_customer_id'
        when purchased_at is null then 'missing_purchase_timestamp'
        when delivered_at < purchased_at then 'delivered_before_purchase'
    end as invalid_reason
from typed
