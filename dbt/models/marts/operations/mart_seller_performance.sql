-- mart_seller_performance.sql
-- Business purpose: One row per seller with aggregated KPIs for seller health monitoring.
-- rank_by_gmv: RANK() window function to identify top-performing sellers.

select
    seller_id,
    seller_state,
    seller_city,
    seller_zip_code,
    total_orders,
    ROUND(on_time_rate * total_orders)              as on_time_orders,
    ROUND(on_time_rate, 4)                          as on_time_rate,
    ROUND(avg_review_score, 2)                      as avg_review_score,
    ROUND(total_gmv, 2)                             as total_gmv,
    ROUND(avg_revenue_per_order, 2)                 as avg_order_value,
    delivered_order_count,
    RANK() OVER (ORDER BY total_gmv DESC)           as rank_by_gmv
from {{ ref('int_sellers_performance') }}
