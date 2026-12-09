{{ config(materialized='view') }}

-- Mikor változott utoljára egy rendelés bármelyik része (rendelés, tétel, fizetés, értékelés)?
-- A tény­táblák inkrementális szűrője ez: a betöltés ideje szerint dolgozunk, nem az esemény
-- ideje szerint, így a hetekkel később érkező kiszállítás vagy értékelés is frissíti a régi sort.
with changes as (
    select order_id, _loaded_at, _replay_day from {{ ref('stg_orders') }}
    union all
    select order_id, _loaded_at, _replay_day from {{ ref('stg_order_items') }}
    union all
    select order_id, _loaded_at, _replay_day from {{ ref('stg_order_payments') }}
    union all
    select order_id, _loaded_at, _replay_day from {{ ref('stg_reviews') }}
)

select order_id, max(_loaded_at) as changed_at, max(_replay_day) as replay_day
from changes
group by 1
