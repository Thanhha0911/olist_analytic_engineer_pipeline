with source as (select * from {{ source('raw_olist', 'products') }}),

renamed as (
    select
        product_id,
        product_category_name as category_name,
        product_name_length as name_length,
        product_description_length as description_length,
        product_photos_qty as photos_qty,
        product_weight_g as weight_g,
        product_length_cm as length_cm,
        product_height_cm as height_cm,
        product_width_cm as width_cm,
        (product_length_cm * product_height_cm * product_width_cm) as volume_cm3,
        _loaded_at
    from source
)

select * from renamed
