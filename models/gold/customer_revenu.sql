-- SQLBook: Code
{{ config(materialized='table',
          schema = 'gold') }}


   select 
        sum(you.somme_commande) as totalSpent,
        cus.customerid,
        cus.full_name 
from  {{ref('customers')}} cus
INNER JOIN {{ref('table_fact_orders')}} you
on cus.customerid = you.customerid
GROUP BY  cus.customerid, cus.full_name