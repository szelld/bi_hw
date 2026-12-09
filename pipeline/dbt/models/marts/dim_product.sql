-- Termék-dimenzió: kategória (portugál, angol), méretek, súlykategória (diszkretizálás).
select
    md5(product_id)             as product_key,
    product_id,
    category_pt,
    category_en,
    weight_g,
    case
        when weight_g is null then 'ismeretlen'
        when weight_g < 500 then '1 - könnyű (<0,5 kg)'
        when weight_g < 2000 then '2 - közepes (0,5–2 kg)'
        when weight_g < 10000 then '3 - nehéz (2–10 kg)'
        else '4 - nagyon nehéz (10+ kg)'
    end                         as weight_class,
    length_cm,
    height_cm,
    width_cm,
    photos_qty,
    product_name_length,
    product_description_length
from {{ ref('stg_products') }}

union all

select '-1', '(ismeretlen)', 'unknown', 'unknown', null, 'ismeretlen', null, null, null, null, null, null
