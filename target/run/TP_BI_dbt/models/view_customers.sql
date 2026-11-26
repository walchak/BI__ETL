
  create view `bronze`.`view_customers__dbt_tmp`
    
    
  as (
    -- SQLBook: Code


select *,
upper(firstname) as firstname_uppercase,
concat( firstname, " ", lastname) as full_name
from  bronze.customers
  );