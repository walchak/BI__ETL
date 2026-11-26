-- SQLBook: Code
{{config(materialized = 'table')}}

{{ dbt_utils.deduplicate(
    relation=ref('view_orders_items'),
    partition_by='orderid, orderitemid',
    order_by='updated_at desc'
)}}