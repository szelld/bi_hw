-- Az adattárház pillanatnyi állapota mutatónként (hosszú formátum): utolsó feldolgozott nap,
-- sorszámok, pótolt (imputált) értékek és feloldatlan helyek aránya.
with metrics as (
    select 'Utolsó feldolgozott nap' as metric, to_char({{ replay_day() }}, 'YYYY-MM-DD') as value, 1 as sort_order
    union all
    select 'Rendelések a tényben', count(*)::text, 2 from {{ ref('fact_order') }}
    union all
    select 'Rendeléstételek a tényben', count(*)::text, 3 from {{ ref('fact_order_item') }}
    union all
    select 'Értékelések a tényben', count(*)::text, 4 from {{ ref('fact_review') }}
    union all
    select 'Karanténban lévő sorok', count(*)::text, 5 from {{ ref('quarantine_rows') }}
    union all
    select 'Pótolt árfolyamú napok aránya (%)',
           round(100.0 * avg(is_imputed::int), 1)::text, 6
    from {{ ref('int_fx_daily') }} where date_day >= cast('2016-09-01' as date)
    union all
    select 'Vevőverziók koordináta nélkül (%)',
           round(100.0 * avg((lat is null)::int), 2)::text, 7
    from {{ ref('dim_customer') }} where customer_key <> '-1'
    union all
    select 'Irányítószám helyett városból feloldott vevők (%)',
           round(100.0 * avg((location_source = 'city')::int), 2)::text, 8
    from {{ ref('dim_customer') }} where customer_key <> '-1'
    union all
    select 'Tételek távolság nélkül (%)',
           round(100.0 * avg((distance_km is null)::int), 2)::text, 9
    from {{ ref('fact_order_item') }}
    union all
    select 'Automatikusan feloldott városnév-sorok (%)',
           round(100.0 * sum(n_rows) filter (where ibge_code is not null) / sum(n_rows), 2)::text, 10
    from {{ ref('int_city_resolved') }}
)

select metric, value, sort_order, now() as refreshed_at
from metrics
