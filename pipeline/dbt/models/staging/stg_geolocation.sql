{{ config(
    materialized='incremental',
    pre_hook="{% if is_incremental() %}delete from {{ this }} where _loaded_at < (select max(_loaded_at) from {{ source('raw', 'geolocation') }}){% endif %}",
    indexes=[{'columns': ['zip_prefix']}]
) }}

-- Táblaként materializálva: a forrás csak inicializáláskor változik, a városnév-normalizálás
-- 1 millió soron drága, ezért nem számoljuk újra minden visszajátszott napon.
-- Irányítószám-előtag -> koordináta pontfelhő (kb. 1 millió sor). A Brazílián kívüli pont hibás.
select
    lpad(geolocation_zip_code_prefix, 5, '0')     as zip_prefix,
    geolocation_lat::double precision              as lat,
    geolocation_lng::double precision              as lng,
    public.normalize_city(geolocation_city)        as city_norm,
    upper(geolocation_state)                       as state,
    _loaded_at,
    case
        when not {{ in_brazil_bbox('geolocation_lat::double precision', 'geolocation_lng::double precision') }}
            then 'outside_brazil_bbox'
    end as invalid_reason
from {{ source('raw', 'geolocation') }}
{% if is_incremental() %}
where _loaded_at > (select coalesce(max(_loaded_at), '1900-01-01') from {{ this }})
{% endif %}
