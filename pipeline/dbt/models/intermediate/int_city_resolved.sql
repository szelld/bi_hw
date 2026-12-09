-- Entitásfeloldás végeredménye: (állam, normalizált névváltozat) -> hivatalos IBGE-település.
-- A gépi illesztést (rapidfuzz) a kézzel ellenőrzött seeds/city_overrides.csv felülírja.
select
    r.state,
    r.city_norm,
    coalesce(o.ibge_code, r.ibge_code)                              as ibge_code,
    coalesce(c.city_name, r.city_name)                              as city_name,
    case when o.ibge_code is not null then 'override' else r.match_method end as match_method,
    r.match_score,
    r.n_rows,
    r.resolved_at
from {{ source('raw', 'city_resolution') }} r
left join {{ ref('city_overrides') }} o
    on o.state = r.state and o.city_norm = r.city_norm
left join {{ ref('stg_population_city') }} c
    on c.ibge_code = o.ibge_code
