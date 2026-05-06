with source as (select * from {{ source('raw_olist', 'geolocation') }}),

deduplicated as (
    select
        *,
        ROW_NUMBER() OVER (PARTITION BY geolocation_zip_code_prefix ORDER BY geolocation_city) as rn
    from source
),

renamed as (
    select
        geolocation_zip_code_prefix as zip_code,
        geolocation_lat as lat,
        geolocation_lng as lng,
        geolocation_city as city,
        geolocation_state as state_code,
        _loaded_at
    from deduplicated
    where rn = 1
)

select * from renamed
