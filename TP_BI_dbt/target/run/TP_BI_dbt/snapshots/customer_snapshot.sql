
          insert into `snapshots`.`customer_snapshot` (`customerid`, `firstname`, `lastname`, `email`, `phone`, `address`, `city`, `state`, `zipcode`, `updated_at`, `firstname_uppercase`, `full_name`, `dbt_updated_at`, `dbt_valid_from`, `dbt_valid_to`, `dbt_scd_id`)
    select DBT_INTERNAL_SOURCE.`customerid`,DBT_INTERNAL_SOURCE.`firstname`,DBT_INTERNAL_SOURCE.`lastname`,DBT_INTERNAL_SOURCE.`email`,DBT_INTERNAL_SOURCE.`phone`,DBT_INTERNAL_SOURCE.`address`,DBT_INTERNAL_SOURCE.`city`,DBT_INTERNAL_SOURCE.`state`,DBT_INTERNAL_SOURCE.`zipcode`,DBT_INTERNAL_SOURCE.`updated_at`,DBT_INTERNAL_SOURCE.`firstname_uppercase`,DBT_INTERNAL_SOURCE.`full_name`,DBT_INTERNAL_SOURCE.`dbt_updated_at`,DBT_INTERNAL_SOURCE.`dbt_valid_from`,DBT_INTERNAL_SOURCE.`dbt_valid_to`,DBT_INTERNAL_SOURCE.`dbt_scd_id`
    from `snapshots`.`customer_snapshot__dbt_tmp` as DBT_INTERNAL_SOURCE
    where DBT_INTERNAL_SOURCE.dbt_change_type = 'insert'

      