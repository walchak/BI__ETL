
  
    

  create  table
    `bronze_gold`.`orderitems_unique__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code


with row_numbered as (
        select
            _inner.*,
            row_number() over (
                partition by orderid, orderitemid
                order by updated_at desc
            ) as rn
        from `bronze`.`view_orders_items` as _inner
    )

    select
        distinct data.*
    from `bronze`.`view_orders_items` as data
    
    natural join row_numbered
    where row_numbered.rn = 1
    )

  