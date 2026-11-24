-- SQLBook: Code
{{ config(materialized='table', schema='silver') }}

select
    orderid,
    orderitemid,
    productid,
    quantity,
    unitprice,
    updated_at,
    TotalPrice
from {{ ref('view_orders_items') }}
where TotalPrice != 0