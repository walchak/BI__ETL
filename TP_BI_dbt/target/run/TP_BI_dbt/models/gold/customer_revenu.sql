
  
    

  create  table
    `bronze_gold`.`customer_revenu__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code



   select 
        sum(you.somme_commande) as totalSpent,
        cus.customerid,
        cus.full_name 
from  `bronze_silver`.`customers` cus
INNER JOIN `bronze_gold`.`table_fact_orders` you
on cus.customerid = you.customerid
GROUP BY  cus.customerid, cus.full_name
    )

  