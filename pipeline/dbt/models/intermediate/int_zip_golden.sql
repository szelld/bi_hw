{{ config(
    materialized='incremental',
    unique_key='zip_prefix',
    indexes=[{'columns': ['zip_prefix'], 'unique': true}]
) }}

-- Golden record irányítószám-előtagonként: egy hivatalos település (többségi szavazás a
-- feloldott névváltozatokból) és egy medián koordináta. A kiugró pontokat két lépésben
-- szűrjük: (1) Brazília befoglaló téglalapja, (2) az előtag első mediánjától 0,5 foknál
-- (~55 km) messzebb eső pontok. Csak akkor számol újra, ha a forrás vagy a feloldás frissült.
with refresh as (
    select
        {% if is_incremental() %}
        (
            (select max(_loaded_at) from {{ ref('stg_geolocation') }}) > (select max(source_loaded_at) from {{ this }})
            or (select max(resolved_at) from {{ ref('int_city_resolved') }}) > (select max(city_resolved_at) from {{ this }})
        )
        {% else %}
        true
        {% endif %} as needed
),

points as (
    select g.* from {{ ref('stg_geolocation') }} g
    cross join refresh
    where refresh.needed and g.invalid_reason is null
),

first_pass as (
    select
        zip_prefix,
        percentile_cont(0.5) within group (order by lat) as lat,
        percentile_cont(0.5) within group (order by lng) as lng
    from points
    group by 1
),

coordinates as (
    select
        p.zip_prefix,
        percentile_cont(0.5) within group (order by p.lat) as lat,
        percentile_cont(0.5) within group (order by p.lng) as lng,
        count(*) as n_points
    from points p
    join first_pass f on f.zip_prefix = p.zip_prefix
    where abs(p.lat - f.lat) < 0.5 and abs(p.lng - f.lng) < 0.5
    group by 1
),

votes as (
    select p.zip_prefix, p.state, c.ibge_code, count(*) as n
    from points p
    left join {{ ref('int_city_resolved') }} c
        on c.state = p.state and c.city_norm = p.city_norm
    group by 1, 2, 3
),

best_city as (
    select distinct on (zip_prefix) zip_prefix, state, ibge_code
    from votes
    order by zip_prefix, (ibge_code is not null) desc, n desc, ibge_code
)

select
    c.zip_prefix,
    b.state,
    b.ibge_code,
    c.lat,
    c.lng,
    c.n_points,
    {{ geog_point('c.lng', 'c.lat') }} as geog,
    (select max(_loaded_at) from {{ ref('stg_geolocation') }}) as source_loaded_at,
    (select max(resolved_at) from {{ ref('int_city_resolved') }}) as city_resolved_at
from coordinates c
join best_city b on b.zip_prefix = c.zip_prefix
