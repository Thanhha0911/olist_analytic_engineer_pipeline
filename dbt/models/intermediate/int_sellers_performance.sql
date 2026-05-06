-- int_sellers_performance.sql
-- Business purpose: One row per seller with aggregated performance KPIs.
-- Includes: total GMV, order count, average review score, on-time delivery rate.
-- Used as a dimension in marts for seller-level analysis.

with sellers as (
    select * from {{ ref('stg_olist__sellers') }}
),

items as (
    select * from {{ ref('stg_olist__order_items') }}
),

lifecycle as (
    select * from {{ ref('int_order_lifecycle') }}
),

reviews as (
    select * from {{ ref('stg_olist__reviews') }}
),

-- Revenue per seller per order
seller_order_revenue as (
    select
        i.seller_id,
        i.order_id,
        SUM(i.item_price)              as order_gmv,
        SUM(i.freight_value)           as order_freight
    from items i
    group by i.seller_id, i.order_id
),

-- Join with lifecycle for delivery metrics
seller_delivery as (
    select
        sor.seller_id,
        sor.order_id,
        sor.order_gmv,
        sor.order_freight,
        l.delivery_status,
        l.delivered_at
    from seller_order_revenue sor
    left join lifecycle l using (order_id)
),

-- Review scores per seller (via order_id → items → seller)
seller_reviews as (
    select
        i.seller_id,
        AVG(r.review_score) as avg_review_score
    from items i
    left join reviews r using (order_id)
    where r.review_score is not null
    group by i.seller_id
)

select
    s.seller_id,
    s.city       as seller_city,
    s.state_code as seller_state,
    s.zip_code   as seller_zip_code,

    -- Volume metrics
    COUNT(distinct sd.order_id)                                             as total_orders,
    SUM(sd.order_gmv)                                                       as total_gmv,
    AVG(sd.order_gmv)                                                       as avg_revenue_per_order,
    SUM(sd.order_freight)                                                   as total_freight_collected,

    -- Delivery performance (only for delivered orders)
    AVG(
        CASE
            WHEN sd.delivered_at is not null AND sd.delivery_status = 'on_time'
            THEN 1.0 ELSE 0.0
        END
    )                                                                       as on_time_rate,

    COUNT(
        CASE WHEN sd.delivered_at is not null THEN 1 END
    )                                                                       as delivered_order_count,

    -- Review quality
    sr.avg_review_score

from sellers s
left join seller_delivery sd  using (seller_id)
left join seller_reviews sr   using (seller_id)
group by
    s.seller_id,
    s.city,
    s.state_code,
    s.zip_code,
    sr.avg_review_score
