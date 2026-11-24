
  create view `bronze`.`view_orders_items__dbt_tmp`
    
    
  as (
    -- SQLBook: Code


select *,
    quantity * unitprice as TotalPrice
from  bronze.orderitems
  );