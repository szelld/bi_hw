-- Naptár-dimenzió: hétvége, brazil munkaszüneti nap, Black Friday (a Nager nem tartalmazza,
-- ezért számoljuk), karácsonyi szezon, árfolyam és inflációs deflátor.
with days as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ var('calendar_start') ~ "' as date)",
        end_date="cast('" ~ var('calendar_end') ~ "' as date) + 1"
    ) }}
),

calendar as (
    select date_day::date as date_day from days
)

select
    c.date_day,
    to_char(c.date_day, 'YYYYMMDD')::int                    as date_key,
    extract(year from c.date_day)::int                      as year,
    extract(quarter from c.date_day)::int                   as quarter,
    extract(month from c.date_day)::int                     as month,
    date_trunc('month', c.date_day)::date                   as month_start,
    date_trunc('week', c.date_day)::date                    as week_start,
    extract(isodow from c.date_day)::int                    as day_of_week,
    (extract(isodow from c.date_day) >= 6)                  as is_weekend,
    (h.holiday_date is not null)                            as is_holiday,
    h.holiday_name,
    {{ is_black_friday('c.date_day') }}                     as is_black_friday,
    (extract(month from c.date_day) = 12
        and extract(day from c.date_day) between 1 and 24)  as is_christmas_season,
    (extract(isodow from c.date_day) < 6
        and h.holiday_date is null)                         as is_business_day,
    fx.usd_brl_rate,
    coalesce(fx.is_imputed, true)                           as fx_is_imputed,
    coalesce(i.deflator, 1.0)                               as ipca_deflator,
    (i.month_start is null)                                 as deflator_is_imputed,
    (c.date_day <= {{ replay_day() }})                      as is_replayed
from calendar c
left join {{ ref('stg_holidays') }} h on h.holiday_date = c.date_day
left join {{ ref('int_fx_daily') }} fx on fx.date_day = c.date_day
left join {{ ref('int_ipca_index') }} i on i.month_start = date_trunc('month', c.date_day)::date
