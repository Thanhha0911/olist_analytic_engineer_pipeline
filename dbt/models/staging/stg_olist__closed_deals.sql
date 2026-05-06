with source as (
    select * from {{ source('raw_olist', 'closed_deals') }}
),

renamed as (
    select
        mql_id,
        seller_id,
        sdr_id,
        sr_id,
        won_date,
        nullif(trim(business_segment), '')         as business_segment,
        nullif(trim(lead_type), '')                as lead_type,
        nullif(trim(lead_behaviour_profile), '')   as lead_behaviour_profile,
        -- Boolean-like flags stored as text in source
        case
            when lower(has_company) = 'true'  then true
            when lower(has_company) = 'false' then false
            else null
        end                                        as has_company,
        case
            when lower(has_gtin) = 'true'  then true
            when lower(has_gtin) = 'false' then false
            else null
        end                                        as has_gtin,
        nullif(trim(average_stock), '')            as average_stock,
        nullif(trim(business_type), '')            as business_type,
        declared_product_catalog_size,
        declared_monthly_revenue,
        _loaded_at
    from source
)

select * from renamed
