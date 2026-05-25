{{ config(materialized='view') }}

with source as (
    select *
    from {{ source('lakehouse', 'silver_payments') }}
),

renamed as (
    select
        md5(
            concat_ws(
                '||',
                coalesce(cast(order_id as string), ''),
                coalesce(cast(payment_sequential as string), ''),
                coalesce(cast(payment_type as string), ''),
                coalesce(cast(payment_value as string), '')
            )
        ) as payment_id,
        cast(order_id as string) as order_id,
        cast(payment_sequential as int) as payment_sequential,
        cast(payment_type as string) as payment_type,
        cast(payment_installments as int) as payment_installments,
        cast(payment_value as double) as payment_value
    from source
    where order_id is not null
      and payment_value > 0
)

select *
from renamed
