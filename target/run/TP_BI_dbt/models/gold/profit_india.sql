
  
    

  create  table
    `bronze_gold`.`profit_india__dbt_tmp`
    
    
      as
    
    (
      -- SQLBook: Code
-- models/gold/profit_us.sql




SELECT
    sales_date,
    SUM(quantity_sold * unit_sell_price)                                         AS total_revenue,
    SUM(quantity_sold * unit_purchase_cost)                                      AS total_cost,
    SUM(quantity_sold * (unit_sell_price - unit_purchase_cost))                  AS total_profit,
    ROUND(SUM(quantity_sold * (unit_sell_price - unit_purchase_cost)) * 0.08906, 2) AS total_profit_eur
FROM `training`.`sales_us`
GROUP BY sales_date


    )

  