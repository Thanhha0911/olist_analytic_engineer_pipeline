with source as (select * from {{ source('raw_olist', 'order_items') }}),

renamed as (
    select
        order_id,
        order_item_id as item_sequence,
        product_id,
        seller_id,
        shipping_limit_date,
        price as item_price,
        freight_value,
        _loaded_at
    from source
)

select * from renamed
