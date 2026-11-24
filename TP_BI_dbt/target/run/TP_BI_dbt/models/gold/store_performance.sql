
  
    

  create  table
    `bronze_gold`.`store_performance__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code


with commandes as (
    select
        storeid,
        sum(somme_commande) as revenu
    from `bronze_gold`.`table_fact_orders`
    group by storeid
),

targets as (
    select
        StoreID as storeid,
        sum(SalesTarget) as target
    from `bronze`.`salestarget`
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
    )

  