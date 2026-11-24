
          
  
    

  create  table
    `snapshots`.`customer_snapshot`
    
    
      as
    
    (
      

    select *,
        md5(concat_ws('|',coalesce(cast(customerid as char), '')
        , coalesce(cast(updated_at as char), '')
        )) as dbt_scd_id,
        updated_at as dbt_updated_at,
        updated_at as dbt_valid_from,
        nullif(updated_at, updated_at) as dbt_valid_to
    from (
        


SELECT * FROM `bronze`.`view_customers`

    ) sbq



    )

  
      