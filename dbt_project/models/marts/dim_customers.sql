{{ config(materialized='table') }}

with customers as (
    select *
    from {{ ref('stg_customers') }}
),

customer_lifetime_value as (
    select *
    from {{ source('lakehouse', 'gold_customer_lifetime_value') }}
)

select
    customers.customer_id,
    customers.customer_unique_id,
    customers.customer_zip_code_prefix,
    customers.customer_city,
    customers.customer_state,
    coalesce(customer_lifetime_value.orders_count, 0) as lifetime_orders_count,
    coalesce(customer_lifetime_value.customer_lifetime_value, 0.0) as customer_lifetime_value,
    coalesce(customer_lifetime_value.average_order_value, 0.0) as average_order_value,
    customer_lifetime_value.first_order_date,
    customer_lifetime_value.last_order_date
from customers
left join customer_lifetime_value
    on customers.customer_unique_id = customer_lifetime_value.customer_unique_id
