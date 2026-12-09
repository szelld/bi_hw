-- Diszkretizált késési sávok × értékelés: dózisfüggés (minél nagyobb a késés, annál rosszabb).
select
    delay_bucket,
    count(*)                                                    as orders,
    count(review_score)                                         as reviews,
    round(avg(review_score), 3)                                 as avg_review_score,
    round(avg((review_score <= 2)::int), 4)                     as low_score_share,
    round(avg((review_score = 5)::int), 4)                      as five_star_share,
    round(avg(delivery_days), 2)                                as avg_delivery_days,
    round(avg(avg_distance_km), 1)                              as avg_distance_km
from {{ ref('fact_order') }}
where is_delivered and delay_bucket is not null
group by 1
