{{ config(indexes=[{'columns': ['customer_id'], 'unique': true}]) }}

-- SCD2 előkészítése: a vevő (customer_unique_id) lakóhelyének verziói a rendeléstörténetből.
-- Egy verzió = egymást követő rendelések ugyanarról az irányítószám-előtagról ("szigetek").
-- Minden rendelés (customer_id) pontosan egy verzióhoz tartozik, így a régi rendelés a régi
-- lakóhelyhez kötődik. A dbt snapshot helyett azért ez a megoldás, mert a történetből
-- determinisztikusan számol: a tömeges (több napot egy futásban betöltő) backfill sem rejti el
-- a köztes lakóhelyeket, és az újrafuttatás ugyanazt adja.
with located as (
    select
        src.customer_id,
        src.customer_unique_id,
        src.zip_prefix,
        src.state,
        o.purchased_at,
        {{ location_columns() }}
    from {{ ref('stg_customers') }} src
    join {{ ref('stg_orders') }} o on o.customer_id = src.customer_id and o.invalid_reason is null
    {{ location_joins('src') }}
),

marked as (
    select
        *,
        case when lag(zip_prefix) over w is distinct from zip_prefix then 1 else 0 end as is_new_version
    from located
    window w as (partition by customer_unique_id order by purchased_at, customer_id)
),

versioned as (
    select
        *,
        sum(is_new_version) over (
            partition by customer_unique_id order by purchased_at, customer_id
            rows between unbounded preceding and current row
        ) as version
    from marked
)

select
    customer_id,
    customer_unique_id,
    version,
    md5(customer_unique_id || '|' || version::text) as customer_key,
    zip_prefix,
    state,
    ibge_code,
    lat,
    lng,
    location_source,
    purchased_at
from versioned
