-- Napi KPI-k a visszajátszott napig (a rendelés napja szerint): bevétel (BRL, USD, reál),
-- rendelésszám, átlagos kosár, késési arány, átlagos értékelés, lemondási arány.
with orders as (
    select
        purchase_date,
        count(*)                                                    as orders,
        count(*) filter (where not is_canceled)                     as valid_orders,
        sum(total_value_brl) filter (where not is_canceled)         as revenue_brl,
        sum(total_value_usd) filter (where not is_canceled)         as revenue_usd,
        sum(n_items) filter (where not is_canceled)                 as items,
        count(*) filter (where is_canceled)                         as canceled_orders,
        count(*) filter (where is_delivered)                        as delivered_orders,
        count(*) filter (where is_late)                             as late_orders,
        sum(delivery_days)                                          as delivery_days_sum,
        count(review_score)                                         as reviews,
        sum(review_score)                                           as review_score_sum
    from {{ ref('fact_order') }}
    group by 1
)

select
    d.date_day,
    d.year,
    d.month_start,
    d.week_start,
    -- a hét teljes-e már a visszajátszott napig (a heti trendek csak a teljes heteket rajzolják)
    (d.week_start + 6 <= {{ replay_day() }})                           as is_complete_week,
    d.is_weekend,
    d.is_holiday,
    d.holiday_name,
    d.is_black_friday,
    d.usd_brl_rate,
    coalesce(o.orders, 0)                                                   as orders,
    coalesce(o.valid_orders, 0)                                             as valid_orders,
    coalesce(o.revenue_brl, 0)                                              as revenue_brl,
    coalesce(o.revenue_usd, 0)                                              as revenue_usd,
    round(coalesce(o.revenue_brl, 0) * d.ipca_deflator, 2)                  as revenue_real_brl,
    coalesce(o.items, 0)                                                    as items,
    round(o.revenue_brl / nullif(o.valid_orders, 0), 2)                     as avg_basket_brl,
    coalesce(o.canceled_orders, 0)                                          as canceled_orders,
    coalesce(o.delivered_orders, 0)                                         as delivered_orders,
    coalesce(o.late_orders, 0)                                              as late_orders,
    coalesce(o.delivery_days_sum, 0)                                        as delivery_days_sum,
    coalesce(o.reviews, 0)                                                  as reviews,
    coalesce(o.review_score_sum, 0)                                         as review_score_sum,
    round(o.late_orders::numeric / nullif(o.delivered_orders, 0), 4)        as late_rate,
    round(o.canceled_orders::numeric / nullif(o.orders, 0), 4)              as cancel_rate,
    round(o.review_score_sum::numeric / nullif(o.reviews, 0), 3)            as avg_review_score
from {{ ref('dim_date') }} d
left join orders o on o.purchase_date = d.date_day
where d.is_replayed and d.date_day >= cast('2016-09-01' as date)
