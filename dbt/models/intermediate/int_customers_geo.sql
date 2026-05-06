-- int_customers_geo.sql
-- Business purpose: Enrich customer records with lat/lng from geolocation table.
-- Geolocation is already deduplicated by zip_code in staging layer (1 row per zip).
-- This enables geographic analysis and distance-based features.

with customers as (
    select * from {{ ref('stg_olist__customers') }}
),

geo as (
    select * from {{ ref('stg_olist__geolocation') }}
)

select
    c.customer_id,
    c.customer_unique_id,
    c.zip_code,
    c.city,
    c.state_code,
    g.lat,
    g.lng,
    c._loaded_at

from customers c
left join geo g on c.zip_code = g.zip_code
