{{ config(severity='warn') }}

-- A visszajátszott időszakban (2017 februárjától) egyetlen napon sem eshet 0-ra a rendelésszám;
-- ha mégis, valószínűleg kimaradt egy napi adag. Figyelmeztetés, nem blokkol.
select date_day, orders
from {{ ref('mart_kpi_daily') }}
where date_day >= cast('2017-02-01' as date)
  and orders = 0
