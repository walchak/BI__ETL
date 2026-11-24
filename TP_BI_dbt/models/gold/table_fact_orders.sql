-- SQLBook: Code
{{ config(materialized='table',
          schema = 'gold') }}


   select count(it.orderid) as nbr_commandes,
        sum(it.TotalPrice) as somme_commande,
        ord.customerid,
        ord.employeeid,
        ord.storeid,
        ord.status
from  {{ref('orders')}} ord 
INNER JOIN {{ref('orders_item')}} it
on ord.orderid = it.orderid
GROUP BY  ord.customerid,
    ord.employeeid,
    ord.storeid,
    ord.status
-- SQLBook: Code
