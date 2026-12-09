-- Lead -> szerződés konverzió marketingforrásonként, illetve a megkötött szerződések
-- teljesítménye üzleti szegmensenként és lead-típusonként.
{% set dims = [('origin', 'origin'), ('business_segment', 'business_segment'), ('lead_type', 'lead_type')] %}

{% for dim_name, dim_col in dims %}
select
    '{{ dim_name }}'                                                    as dimension,
    {{ dim_col }}                                                       as dimension_value,
    count(*)                                                            as leads,
    count(*) filter (where is_closed)                                   as closed_deals,
    {% if dim_name == 'origin' %}
    round(avg(is_closed::int), 4)                                       as conversion_rate,
    {% else %}
    null::numeric                                                       as conversion_rate,
    {% endif %}
    round(avg(days_to_close) filter (where is_closed), 1)               as avg_days_to_close,
    percentile_cont(0.5) within group (order by days_to_close)
        filter (where is_closed)                                        as median_days_to_close,
    count(*) filter (where has_sales)                                   as sellers_with_sales,
    sum(revenue_180d)                                                   as revenue_180d_brl,
    round(sum(revenue_180d) / nullif(count(*) filter (where is_closed), 0), 2) as revenue_180d_per_deal_brl
from {{ ref('fact_seller_lead') }}
{% if dim_name != 'origin' %}where is_closed{% endif %}
group by 2
{% if not loop.last %}union all{% endif %}
{% endfor %}
