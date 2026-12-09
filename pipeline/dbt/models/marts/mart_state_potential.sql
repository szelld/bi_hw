-- Piaci potenciál államonként és évente: rendelés és bevétel 1000 lakosra, illetve az egy főre
-- jutó GDP-hez viszonyítva. A 2018-as népesség módszertani törést tartalmaz (methodology_break).
with sales as (
    select
        customer_state                              as state,
        extract(year from purchase_date)::int       as year,
        count(*)                                    as orders,
        count(distinct customer_key)                as customers,
        sum(total_value_brl)                        as revenue_brl,
        round(avg(review_score), 3)                 as avg_review_score,
        round(avg(is_late::int) filter (where is_delivered), 4) as late_rate,
        round(avg(delivery_days), 2)                as avg_delivery_days
    from {{ ref('fact_order') }}
    where not is_canceled and customer_state is not null
    group by 1, 2
)

select
    s.state,
    'BR-' || s.state                                                    as iso_code,
    s.state_name,
    s.region,
    p.year,
    make_date(p.year, 1, 1)                                             as year_start,
    p.population,
    p.methodology_break,
    round(g.gdp_brl / nullif(p.population, 0), 2)                       as gdp_per_capita_brl,
    coalesce(sa.orders, 0)                                              as orders,
    coalesce(sa.customers, 0)                                           as customers,
    coalesce(sa.revenue_brl, 0)                                         as revenue_brl,
    round(coalesce(sa.orders, 0) * 1000.0 / p.population, 4)            as orders_per_1000,
    round(coalesce(sa.revenue_brl, 0) * 1000.0 / p.population, 2)       as revenue_per_1000_brl,
    -- a bevétel az állam GDP-jének hány milliomod része
    round(coalesce(sa.revenue_brl, 0) * 1e6 / nullif(g.gdp_brl, 0), 3)  as revenue_per_million_gdp,
    sa.avg_review_score,
    sa.late_rate,
    sa.avg_delivery_days
from {{ ref('states') }} s
join {{ ref('stg_population_state') }} p on p.state = s.state
left join {{ ref('stg_gdp_state') }} g on g.state = s.state and g.year = p.year
left join sales sa on sa.state = s.state and sa.year = p.year
where p.year <= extract(year from {{ replay_day() }})
