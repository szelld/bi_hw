{#
  A visszajátszott "mai nap". A napi betöltés írja a raw.replay_state táblába; így a dbt-nek
  nem kell futásonként változó --vars paramétert adni (az minden nap teljes újraelemzést,
  azaz +10 mp-et jelentene a percenkénti visszajátszásban).
#}
{% macro replay_day() -%}
    (select replay_day from {{ source('raw', 'replay_state') }})
{%- endmacro %}

{# Szélesség/hosszúság -> PostGIS geography pont (WGS84). #}
{% macro geog_point(lng, lat) -%}
    st_setsrid(st_makepoint({{ lng }}, {{ lat }}), 4326)::geography
{%- endmacro %}

{# Brazília befoglaló téglalapja: az ezen kívüli koordináta hibás. #}
{% macro in_brazil_bbox(lat, lng) -%}
    ({{ lat }} between -34.0 and 5.5 and {{ lng }} between -74.5 and -32.0)
{%- endmacro %}

{# Diszkretizálás: szállítási késés sávjai (az ígért dátumhoz képest, napban). #}
{% macro delay_bucket(delay_days) -%}
    case
        when {{ delay_days }} is null then null
        when {{ delay_days }} < 0 then '1 - korán'
        when {{ delay_days }} = 0 then '2 - időben'
        when {{ delay_days }} <= 3 then '3 - 1–3 nap késés'
        when {{ delay_days }} <= 7 then '4 - 4–7 nap késés'
        else '5 - 8+ nap késés'
    end
{%- endmacro %}

{# Black Friday: a november negyedik csütörtökét (Thanksgiving) követő péntek. #}
{% macro is_black_friday(date_col) -%}
    (
        extract(month from {{ date_col }}) = 11
        and extract(isodow from {{ date_col }}) = 5
        and extract(day from {{ date_col }} - interval '1 day') between 22 and 28
    )
{%- endmacro %}
