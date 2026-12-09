-- Vevő-dimenzió customer_unique_id szinten, SCD2: ha a vevő lakóhelye két rendelés között
-- változik, új verzió (sor) keletkezik valid_from/valid_to határokkal; a régi rendelés a régi
-- lakóhelyhez tartozó sorra mutat.
with versions as (
    select
        customer_key,
        customer_unique_id,
        version,
        min(purchased_at)                    as valid_from,
        max(zip_prefix)                      as zip_prefix,
        max(state)                           as state,
        max(ibge_code)                       as ibge_code,
        max(lat)                             as lat,
        max(lng)                             as lng,
        max(location_source)                 as location_source,
        count(*)                             as orders_in_version
    from {{ ref('int_customer_versions') }}
    group by 1, 2, 3
)

select
    v.customer_key,
    v.customer_unique_id,
    v.version,
    v.valid_from,
    lead(v.valid_from) over (partition by v.customer_unique_id order by v.version)              as valid_to,
    (lead(v.valid_from) over (partition by v.customer_unique_id order by v.version) is null)    as is_current,
    v.zip_prefix,
    v.state,
    {{ geography_key('v.ibge_code', 'v.state') }}                                               as geography_key,
    v.lat,
    v.lng,
    v.location_source,
    v.orders_in_version
from versions v

union all

select '-1', '(ismeretlen)', 0, null, null, true, null, null, '-1', null, null, 'none', 0
