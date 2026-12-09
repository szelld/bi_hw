select
    mql_id,
    first_contact_date::date                      as first_contact_date,
    landing_page_id,
    coalesce(nullif(origin, ''), 'unknown')       as origin,
    _loaded_at,
    _replay_day
from {{ source('raw', 'leads') }}
