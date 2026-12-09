-- A pótolt (hétvégi/ünnepnapi) árfolyam mindig a megelőző jegyzett érték, és sosem a jövőből jön.
select d.date_day, d.usd_brl_rate, d.rate_source_date, f.usd_brl_rate as source_rate
from {{ ref('int_fx_daily') }} d
join {{ ref('stg_fx') }} f on f.rate_date = d.rate_source_date
where d.date_day >= (select min(rate_date) from {{ ref('stg_fx') }})
  and (d.rate_source_date > d.date_day
       or d.usd_brl_rate <> f.usd_brl_rate
       or (d.is_imputed and d.rate_source_date = d.date_day))
