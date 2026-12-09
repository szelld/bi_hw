-- Tény: egy marketing-lead (MQL). Megkötve-e, napok a megkötésig, szegmens, és a megkötött
-- eladó későbbi bevétele a szerződéstől számított 90/180 napban (a piactéri rendelésekből).
with seller_sales as (
    select
        d.mql_id,
        min(i.purchase_date)                                                                   as first_sale_date,
        sum(i.price_brl) filter (where i.purchase_date <= d.won_at::date + 90)                 as revenue_90d,
        sum(i.price_brl) filter (where i.purchase_date <= d.won_at::date + 180)                as revenue_180d,
        count(distinct i.order_id) filter (where i.purchase_date <= d.won_at::date + 180)      as orders_180d
    from {{ ref('stg_closed_deals') }} d
    join {{ ref('dim_seller') }} s on s.seller_id = d.seller_id
    join {{ ref('fact_order_item') }} i
        on i.seller_key = s.seller_key and i.purchase_date >= d.won_at::date and not i.is_canceled
    group by 1
)

select
    l.mql_id,
    l.first_contact_date,
    l.origin,
    l.landing_page_id,
    (d.mql_id is not null)                              as is_closed,
    d.won_at::date                                      as won_date,
    (d.won_at::date - l.first_contact_date)             as days_to_close,
    d.seller_id,
    coalesce(s.seller_key, '-1')                        as seller_key,
    d.business_segment,
    d.lead_type,
    d.business_type,
    d.lead_behaviour_profile,
    d.declared_monthly_revenue,
    ss.first_sale_date,
    (ss.first_sale_date is not null)                    as has_sales,
    coalesce(ss.revenue_90d, 0)                         as revenue_90d,
    coalesce(ss.revenue_180d, 0)                        as revenue_180d,
    coalesce(ss.orders_180d, 0)                         as orders_180d
from {{ ref('stg_leads') }} l
left join {{ ref('stg_closed_deals') }} d on d.mql_id = l.mql_id
left join {{ ref('dim_seller') }} s on s.seller_id = d.seller_id
left join seller_sales ss on ss.mql_id = l.mql_id
