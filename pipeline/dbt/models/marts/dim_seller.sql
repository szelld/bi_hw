-- Eladó-dimenzió golden településsel és koordinátával.
select
    md5(src.seller_id)                                   as seller_key,
    src.seller_id,
    src.zip_prefix,
    src.state,
    {{ geography_key('coalesce(zg.ibge_code, cr.ibge_code)', 'src.state') }} as geography_key,
    {{ location_columns() }}
from {{ ref('stg_sellers') }} src
{{ location_joins('src') }}

union all

select '-1', '(ismeretlen)', null, null, '-1', null, null, null, 'none'
