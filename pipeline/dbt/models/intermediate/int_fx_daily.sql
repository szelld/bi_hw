-- Napi USD/BRL árfolyam a visszajátszott napig. Hétvégén és ünnepnapon (vagy API-kiesésnél)
-- nincs jegyzés: ott az előző érvényes érték kerül be, is_imputed = true jelzővel.
with days as (
    select generate_series(
        cast('{{ var("calendar_start") }}' as date), {{ replay_day() }}::timestamp, interval '1 day'
    )::date as date_day
)

select
    d.date_day,
    coalesce(last_known.usd_brl_rate, first_known.usd_brl_rate)     as usd_brl_rate,
    (exact.rate_date is null)                                        as is_imputed,
    coalesce(last_known.rate_date, first_known.rate_date)            as rate_source_date
from days d
left join {{ ref('stg_fx') }} exact on exact.rate_date = d.date_day
left join lateral (
    select f.rate_date, f.usd_brl_rate from {{ ref('stg_fx') }} f
    where f.rate_date <= d.date_day order by f.rate_date desc limit 1
) last_known on true
left join lateral (
    select f.rate_date, f.usd_brl_rate from {{ ref('stg_fx') }} f order by f.rate_date limit 1
) first_known on true
