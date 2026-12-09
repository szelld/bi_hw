select date::date as month_start, ipca_pct::numeric(8, 4) as ipca_pct
from {{ source('raw', 'ipca') }}
