-- SQLBook: Code
{% snapshot customer_snapshot %}
{{
    config(
        target_schema='snapshots',
    unique_key='customerid',
    strategy='timestamp',
    updated_at='updated_at'

)}}

SELECT * FROM {{ref('view_customers')}}

{% endsnapshot %}