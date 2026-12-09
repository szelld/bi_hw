-- Földrajz-dimenzió: település (IBGE-kód) -> állam -> régió hierarchia (ez a lefúrási út),
-- népességgel és egy főre jutó GDP-vel (2017-es értékek; az évenkénti a mart_state_potential-ban).
-- Államonként van egy "ismeretlen település" sor, és egy -1 kulcsú teljesen ismeretlen sor:
-- így egy feloldatlan városnév nem ejti ki a tényt a riportból.
with state_stats as (
    select
        s.state,
        s.state_name,
        s.region,
        p.population                                  as state_population,
        (g.gdp_brl / nullif(p.population, 0))::numeric(12, 2) as state_gdp_per_capita
    from {{ ref('states') }} s
    left join {{ ref('stg_population_state') }} p on p.state = s.state and p.year = 2017
    left join {{ ref('stg_gdp_state') }} g on g.state = s.state and g.year = 2017
),

cities as (
    select
        md5('city:' || c.ibge_code)   as geography_key,
        c.ibge_code,
        c.city_name,
        c.state,
        c.population                  as city_population,
        cc.lat,
        cc.lng,
        true                          as is_resolved_city
    from {{ ref('stg_population_city') }} c
    left join {{ ref('int_city_centroid') }} cc on cc.ibge_code = c.ibge_code
),

unknown_city as (
    select
        md5('state:' || state)        as geography_key,
        null::text                    as ibge_code,
        '(ismeretlen település)'      as city_name,
        state,
        null::bigint                  as city_population,
        null::double precision        as lat,
        null::double precision        as lng,
        false                         as is_resolved_city
    from {{ ref('states') }}
),

unioned as (
    select * from cities
    union all
    select * from unknown_city
)

select
    u.geography_key,
    u.ibge_code,
    u.city_name,
    u.state,
    'BR-' || u.state                  as iso_code,
    s.state_name,
    s.region,
    u.city_population,
    u.lat,
    u.lng,
    u.is_resolved_city,
    s.state_population,
    s.state_gdp_per_capita
from unioned u
join state_stats s on s.state = u.state

union all

select '-1', null, '(ismeretlen)', null, null, '(ismeretlen)', '(ismeretlen)', null, null, null, false, null, null
