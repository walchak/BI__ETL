
  
    

  create  table
    `bronze_silver`.`orders_item__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code


select
    orderid,
    orderitemid,
    productid,
    quantity,
    unitprice,
    updated_at,
    TotalPrice
from `bronze`.`view_orders_items`
where TotalPrice != 0
    )

  