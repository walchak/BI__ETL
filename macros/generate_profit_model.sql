-- SQLBook: Code
{% macro generate_profit_model(table_name, rate_var='eur_rate_us') %}

{% set eur_rate = var(rate_var, 1) %}

SELECT
    sales_date,
    SUM(quantity_sold * unit_sell_price)                                         AS total_revenue,
    SUM(quantity_sold * unit_purchase_cost)                                      AS total_cost,
    SUM(quantity_sold * (unit_sell_price - unit_purchase_cost))                  AS total_profit,
    ROUND(SUM(quantity_sold * (unit_sell_price - unit_purchase_cost)) * {{ eur_rate }}, 2) AS total_profit_eur
FROM {{ source('training', 'sales_us') }}
GROUP BY sales_date

{% endmacro %}