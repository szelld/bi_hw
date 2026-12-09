-- RFM vevőnként (customer_unique_id): Recency (nap a visszajátszott naptól), Frequency
-- (rendelések), Monetary (összköltés); kvintilis pontok és szegmenscímke.
-- A gyakoriság az Olistban alig szór (a vevők ~97%-a egyszer vásárol), ezért az F pont
-- rögzített határokkal készül (1 rendelés = 1, 2 = 3, 3+ = 5), nem kvintilisekkel.
with orders as (
    select
        cv.customer_unique_id,
        fo.purchase_date,
        fo.total_value_brl,
        fo.customer_state
    from {{ ref('fact_order') }} fo
    join (select distinct customer_key, customer_unique_id from {{ ref('int_customer_versions') }}) cv
        on cv.customer_key = fo.customer_key
    where not fo.is_canceled
),

rfm as (
    select
        customer_unique_id,
        ({{ replay_day() }} - max(purchase_date))       as recency_days,
        count(*)                                        as frequency,
        sum(total_value_brl)                            as monetary,
        min(purchase_date)                              as first_purchase_date,
        max(purchase_date)                              as last_purchase_date,
        (array_agg(customer_state order by purchase_date desc))[1] as state
    from orders
    group by 1
),

scored as (
    select
        *,
        6 - ntile(5) over (order by recency_days)       as r_score,
        case when frequency >= 3 then 5 when frequency = 2 then 3 else 1 end as f_score,
        ntile(5) over (order by monetary)               as m_score
    from rfm
)

select
    *,
    (frequency > 1) as is_repeat_customer,
    case
        when f_score >= 3 and r_score >= 4 then 'Bajnok (visszatérő, friss)'
        when f_score >= 3 then 'Visszatérő'
        when r_score >= 4 and m_score >= 4 then 'Új, nagy értékű'
        when r_score >= 4 then 'Új'
        when r_score <= 2 and m_score >= 4 then 'Elvesztés előtt (nagy értékű)'
        when r_score <= 2 then 'Lemorzsolódott'
        else 'Átlagos'
    end as segment
from scored
