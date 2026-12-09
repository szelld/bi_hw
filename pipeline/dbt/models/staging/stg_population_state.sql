-- Államonkénti becsült népesség. Az IBGE 2018-ban módszertant váltott (methodology_break).
select
    s.state,
    p.year::int                 as year,
    p.value::bigint             as population,
    (p.year >= 2018)            as methodology_break
from {{ source('raw', 'ibge_population_state') }} p
join {{ ref('states') }} s on s.uf_code = p.code
