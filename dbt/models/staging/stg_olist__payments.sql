with source as (select * from {{ source('raw_olist', 'order_payments') }}),

renamed as (
    select
        order_id,
        payment_sequential as payment_sequence,
        payment_type as payment_method,
        payment_installments,
        payment_value,
        _loaded_at
    from source
)

select * from renamed
