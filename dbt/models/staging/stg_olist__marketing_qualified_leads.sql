with source as (
    select * from {{ source('raw_olist', 'marketing_qualified_leads') }}
),

renamed as (
    select
        mql_id,
        first_contact_date,
        landing_page_id,
        nullif(trim(origin), '')    as origin,
        _loaded_at
    from source
)

select * from renamed
