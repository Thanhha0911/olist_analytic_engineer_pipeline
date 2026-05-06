with source as (select * from {{ source('raw_olist', 'product_category_translation') }}),

renamed as (
    select
        product_category_name,
        product_category_name_english,
        _loaded_at
    from source
)

select * from renamed
