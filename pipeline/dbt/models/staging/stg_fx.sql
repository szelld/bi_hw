select date::date as rate_date, rate::numeric(10, 4) as usd_brl_rate
from {{ source('raw', 'fx_usd_brl') }}
