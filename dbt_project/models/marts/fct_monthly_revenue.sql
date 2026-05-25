{{ config(materialized='table') }}

with source as (
    select *
    from {{ source('lakehouse', 'gold_monthly_revenue') }}
)

select
    cast(order_purchase_month as date) as order_purchase_month,
    cast(monthly_revenue as double) as monthly_revenue,
    cast(total_orders as bigint) as total_orders,
    cast(payment_transactions as bigint) as payment_transactions,
    cast(average_payment_value as double) as average_payment_value,
    cast(average_order_value as double) as average_order_value
from source
where order_purchase_month is not null
