-- A hivatalos településlista (5570 település) IBGE-kóddal és népességgel.
select
    p.code                                              as ibge_code,
    regexp_replace(p.name, ' - [A-Z]{2}$', '')          as city_name,
    s.state,
    p.year::int                                         as year,
    p.value::bigint                                     as population
from {{ source('raw', 'ibge_population_city') }} p
join {{ ref('states') }} s on s.uf_code = left(p.code, 2)
where p.year = 2017
