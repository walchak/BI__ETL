
  
    

  create  table
    `bronze_gold`.`revenue_par_magasin__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code


   select sum(it.TotalPrice) as somme_commande,
        ord.storeid
from  `bronze_silver`.`orders` ord 
INNER JOIN `bronze_silver`.`orders_item` it
on ord.orderid = it.orderid
GROUP BY  
    ord.storeid

-- SQLBook: Code
    )

  