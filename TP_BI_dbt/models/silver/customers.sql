-- SQLBook: Code
{{ config(materialized='table', schema='silver') }}

select *
from {{ ref('view_customers') }}
