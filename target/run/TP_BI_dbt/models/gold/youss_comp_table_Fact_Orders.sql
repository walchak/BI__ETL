
  
    

  create  table
    `bronze_gold`.`youss_comp_table_Fact_Orders__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code



   select count(it.orderid) as nbr_commandes,
        sum(it.TotalPrice) as somme_commande,
        ord.customerid,
        ord.employeeid,
        ord.storeid,
        ord.status
from  `bronze_silver`.`orders` ord 
INNER JOIN `bronze_silver`.`orders_item` it
on ord.orderid = it.orderid
GROUP BY  ord.customerid,
    ord.employeeid,
    ord.storeid,
    ord.status
-- SQLBook: Code
    )

  