{#
  Egy (zip_prefix, state, city_norm) hármast tartalmazó reláció helyének feloldása:
  1. golden irányítószám-rekord (település + medián koordináta),
  2. ha az előtag hiányzik: a városnév entitásfeloldása + a település középpontja.
  A hívó a `src` aliasú relációhoz kapcsolja (left join-ok), és ezeket az oszlopokat kapja:
  ibge_code, lat, lng, location_source.
#}
{% macro location_joins(src) %}
    left join {{ ref('int_zip_golden') }} zg on zg.zip_prefix = {{ src }}.zip_prefix
    left join {{ ref('int_city_resolved') }} cr on cr.state = {{ src }}.state and cr.city_norm = {{ src }}.city_norm
    left join {{ ref('int_city_centroid') }} cc on cc.ibge_code = coalesce(zg.ibge_code, cr.ibge_code)
{% endmacro %}

{% macro location_columns() %}
    coalesce(zg.ibge_code, cr.ibge_code)        as ibge_code,
    coalesce(zg.lat, cc.lat)                    as lat,
    coalesce(zg.lng, cc.lng)                    as lng,
    case
        when zg.zip_prefix is not null then 'zip'
        when cc.ibge_code is not null then 'city'
        else 'none'
    end                                         as location_source
{% endmacro %}

{# Földrajz-dimenzió kulcsa: település, ha feloldott; különben az állam "ismeretlen település" sora. #}
{% macro geography_key(ibge_code, state) -%}
    case
        when {{ ibge_code }} is not null then md5('city:' || {{ ibge_code }})
        when {{ state }} is not null then md5('state:' || {{ state }})
        else '-1'
    end
{%- endmacro %}
