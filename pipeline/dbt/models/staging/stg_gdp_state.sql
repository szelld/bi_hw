-- Állami GDP folyó áron; a forrás ezer BRL-ben adja.
select
    s.state,
    g.year::int                          as year,
    (g.value * 1000)::numeric(18, 0)     as gdp_brl
from {{ source('raw', 'ibge_gdp_state') }} g
join {{ ref('states') }} s on s.uf_code = g.code
