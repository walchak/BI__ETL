-- SQLBook: Code
{{ config(materialized='table', schema='silver') }}

select
    orderid,
    orderdate,
    customerid,
    employeeid,
    storeid,
    status,
    updated_at,
    StatusDescription
from {{ ref('view_orders') }}