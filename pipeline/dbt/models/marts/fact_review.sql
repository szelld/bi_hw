{{ config(
    materialized='incremental',
    unique_key='order_id',
    indexes=[{'columns': ['order_id'], 'unique': true}, {'columns': ['_replay_day']}]
) }}

-- Tény: egy (érvényes) értékelés; rendelésenként legfeljebb egy. A kapcsolódó rendelés késése
-- is itt van, így ha a kiszállítás az értékelés után derül ki, a sor frissül.
with changed as (
    select order_id, changed_at, replay_day
    from {{ ref('int_order_changes') }}
    {% if is_incremental() %}
    where changed_at > (select coalesce(max(_loaded_at), '1900-01-01') from {{ this }})
    {% endif %}
)

select
    r.review_id,
    r.order_id,
    fo.customer_key,
    fo.customer_geography_key,
    fo.customer_state,
    fo.main_seller_key,
    fo.main_product_key,
    r.answered_at::date                                                               as review_date,
    r.created_at,
    r.answered_at,
    r.review_score,
    r.has_comment,
    (r.comment_title is not null)                                                     as has_title,
    r.comment_title,
    r.comment_message,
    round((extract(epoch from (r.answered_at - r.created_at)) / 86400.0)::numeric, 2) as response_days,
    fo.purchase_date,
    fo.is_delivered,
    fo.delay_days,
    fo.is_late,
    fo.delay_bucket,
    fo.avg_distance_km,
    ch.changed_at                                                                     as _loaded_at,
    ch.replay_day                                                                     as _replay_day
from {{ ref('stg_reviews') }} r
join changed ch on ch.order_id = r.order_id
join {{ ref('fact_order') }} fo on fo.order_id = r.order_id
where r.invalid_reason is null
