-- A staging érvényességi szabályain megbukott sorok, elkülönítve (nem jutnak a martokba).
-- Egy közös táblában, a sor azonosítójával és az okkal; ebből számol az adatminőség-dashboard.
select 'orders' as source_table, order_id as row_key, invalid_reason, _replay_day, _loaded_at
from {{ ref('stg_orders') }} where invalid_reason is not null

union all

select 'order_items', order_id || '|' || order_item_id::text, invalid_reason, _replay_day, _loaded_at
from {{ ref('stg_order_items') }} where invalid_reason is not null

union all

select 'order_reviews', review_id || '|' || order_id, invalid_reason, _replay_day, _loaded_at
from {{ ref('stg_reviews') }} where invalid_reason is not null

union all

select 'geolocation', zip_prefix || '|' || lat::text || '|' || lng::text, invalid_reason, null::date, _loaded_at
from {{ ref('stg_geolocation') }} where invalid_reason is not null
