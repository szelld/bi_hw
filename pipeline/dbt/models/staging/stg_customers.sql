-- customer_id rendelésenként új; a valódi vevő a customer_unique_id.
select
    customer_id,
    customer_unique_id,
    lpad(customer_zip_code_prefix, 5, '0')        as zip_prefix,
    customer_city                                  as city_raw,
    public.normalize_city(customer_city)           as city_norm,
    upper(customer_state)                          as state,
    _loaded_at,
    _replay_day
from {{ source('raw', 'customers') }}
