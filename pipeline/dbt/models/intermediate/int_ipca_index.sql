-- IPCA-láncindex és deflátor: a havi inflációból számolt árszint, a legutolsó ismert hónap
-- áraira vetítve (a visszajátszás végén ez 2018. augusztus). reál érték = nominális * deflator
with chained as (
    select
        month_start,
        ipca_pct,
        exp(sum(ln(1 + ipca_pct / 100.0)) over (order by month_start)) as price_index
    from {{ ref('stg_ipca') }}
)

select
    month_start,
    ipca_pct,
    price_index,
    (last_value(price_index) over (order by month_start rows between unbounded preceding and unbounded following)
        / price_index)::numeric(10, 6) as deflator
from chained
