
  
    

  create  table
    `bronze_silver`.`orders__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code


select
    orderid,
    orderdate,
    customerid,
    employeeid,
    storeid,
    status,
    updated_at,
    StatusDescription
from `bronze`.`view_orders`
    )

  