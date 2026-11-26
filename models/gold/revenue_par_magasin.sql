-- SQLBook: Code
{{ config(materialized='table',
          schema = 'gold') }}

   select sum(it.TotalPrice) as somme_commande,
        ord.storeid
from  {{ref('orders')}} ord 
INNER JOIN {{ref('orders_item')}} it
on ord.orderid = it.orderid
GROUP BY  
    ord.storeid

-- SQLBook: Code
