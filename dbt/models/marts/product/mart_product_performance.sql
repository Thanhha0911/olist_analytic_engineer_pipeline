-- mart_product_performance.sql
-- Business purpose: One row per product category (English name).
-- Metrics: sales volume, revenue, quality signals (review, cancellation rate), avg weight.

with items as (
    select * from {{ ref('stg_olist__order_items') }}
),

orders as (
    select order_id, order_status
    from {{ ref('stg_olist__orders') }}
),

products as (
    select * from {{ ref('stg_olist__products') }}
),

reviews as (
    select order_id, review_score
    from {{ ref('stg_olist__reviews') }}
),

-- Read translation directly from raw_olist schema (listed in _sources.yml)
translation as (
    select
        product_category_name,
        product_category_name_english
    from {{ ref('stg_olist__product_category_translation') }}
),

-- Enrich items with product and order metadata
item_detail as (
    select
        i.order_id,
        i.item_price,
        p.category_name,
        p.weight_g,
        o.order_status,
        r.review_score,
        t.product_category_name_english as category_english
    from items i
    left join products p   using (product_id)
    left join orders o     using (order_id)
    left join reviews r    using (order_id)
    left join translation t on p.category_name = t.product_category_name
)

select
    COALESCE(category_english, category_name, 'uncategorized')     as category,
    COUNT(distinct order_id)                                        as total_orders,
    ROUND(SUM(item_price), 2)                                       as total_revenue,
    ROUND(AVG(item_price), 2)                                       as avg_price,
    ROUND(AVG(review_score), 2)                                     as avg_review_score,
    ROUND(
        COUNT(CASE WHEN order_status = 'canceled' THEN 1 END) * 100.0
        / NULLIF(COUNT(distinct order_id), 0)
    , 2)                                                              as cancellation_rate,
    ROUND(AVG(weight_g), 1)                                         as avg_weight_g
from item_detail
group by COALESCE(category_english, category_name, 'uncategorized')
order by total_revenue desc
