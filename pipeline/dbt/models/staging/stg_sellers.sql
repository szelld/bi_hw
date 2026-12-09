select
    seller_id,
    lpad(seller_zip_code_prefix, 5, '0')          as zip_prefix,
    seller_city                                    as city_raw,
    public.normalize_city(seller_city)             as city_norm,
    upper(seller_state)                            as state
from {{ source('raw', 'sellers') }}
