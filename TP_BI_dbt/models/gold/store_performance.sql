-- SQLBook: Code
{{ config(materialized='table', schema='gold') }}

with commandes as (
    select
        storeid,
        sum(somme_commande) as revenu
    from {{ ref('table_fact_orders') }}
    group by storeid
),

targets as (
    select
        StoreID as storeid,
        sum(SalesTarget) as target
    from {{ ref('salestarget') }}
    group by StoreID
)

select
    t.storeid,
    t.target                              as SalesTarget,
    coalesce(c.revenu, 0)                 as actualRevenu,
    coalesce(c.revenu, 0) - t.target      as Delta
from targets t
left join commandes c
    on t.storeid = c.storeid
-- SQLBook: Code
