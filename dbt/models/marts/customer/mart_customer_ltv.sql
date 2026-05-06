-- mart_customer_ltv.sql
-- Business purpose: One row per unique customer with lifetime value metrics.
-- Uses customer_unique_id (not customer_id) so repeat buyers are aggregated correctly.
-- customer_segment: NTILE(4) by total_revenue — 1=highest value, 4=lowest value.

with customer_orders as (
    select
        c.customer_unique_id,
        f.purchased_at,
        f.order_revenue,
        f.order_id
    from {{ ref('mart_finance') }} f
    join {{ ref('stg_olist__customers') }} c using (customer_id)
    where f.order_status = 'delivered'
),

customer_agg as (
    select
        customer_unique_id,
        MIN(purchased_at)                                           as first_order_at,
        MAX(purchased_at)                                           as last_order_at,
        COUNT(distinct order_id)                                    as total_orders,
        SUM(order_revenue)                                          as total_revenue,
        AVG(order_revenue)                                          as avg_order_value,
        datediff('day', MIN(purchased_at), MAX(purchased_at))       as customer_lifetime_days
    from customer_orders
    group by customer_unique_id
)

select
    customer_unique_id,
    first_order_at,
    last_order_at,
    total_orders,
    ROUND(total_revenue, 2)                                         as total_revenue,
    ROUND(avg_order_value, 2)                                       as avg_order_value,
    customer_lifetime_days,
    -- Segment 1 = highest LTV quartile, 4 = lowest
    NTILE(4) OVER (ORDER BY total_revenue DESC)                     as customer_segment
from customer_agg
