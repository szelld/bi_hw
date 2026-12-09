-- Termékek: elgépelt oszlopnevek (lenght) javítása, kategória angol fordítása,
-- hiányzó kategória -> 'unknown' (a sor nem tűnik el).
select
    p.product_id,
    coalesce(nullif(p.product_category_name, ''), 'unknown')                      as category_pt,
    coalesce(t.product_category_name_english,
             nullif(p.product_category_name, ''), 'unknown')                      as category_en,
    nullif(p.product_name_lenght, '')::numeric::int                               as product_name_length,
    nullif(p.product_description_lenght, '')::numeric::int                        as product_description_length,
    nullif(p.product_photos_qty, '')::numeric::int                                as photos_qty,
    nullif(p.product_weight_g, '')::numeric                                       as weight_g,
    nullif(p.product_length_cm, '')::numeric                                      as length_cm,
    nullif(p.product_height_cm, '')::numeric                                      as height_cm,
    nullif(p.product_width_cm, '')::numeric                                       as width_cm
from {{ source('raw', 'products') }} p
left join {{ source('raw', 'category_translation') }} t
    on t.product_category_name = p.product_category_name
