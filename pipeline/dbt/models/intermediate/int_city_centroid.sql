-- Település-középpont a golden irányítószám-koordinátákból (pontszámmal súlyozva).
-- Tartalék, ha egy vevő/eladó irányítószám-előtagja hiányzik a földrajzi táblából.
select
    ibge_code,
    sum(lat * n_points) / sum(n_points) as lat,
    sum(lng * n_points) / sum(n_points) as lng,
    count(*)                            as n_zip_prefixes
from {{ ref('int_zip_golden') }}
where ibge_code is not null
group by 1
