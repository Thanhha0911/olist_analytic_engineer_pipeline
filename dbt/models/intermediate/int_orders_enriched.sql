-- int_orders_enriched.sql
-- Business logic:
-- Aggregate order_items để lấy tổng số items, total revenue trước freight
-- Aggregate payments để lấy total payment amount, payment method chính (arg_max by value)
-- Join với customer để có state của customer

with orders as (select * from {{ ref('stg_olist__orders') }}),

items_agg as (
    select
        order_id,
        COUNT(*)                        as item_count,
        SUM(item_price)                 as items_subtotal,
        SUM(freight_value)              as total_freight,
        SUM(item_price + freight_value) as order_revenue
    from {{ ref('stg_olist__order_items') }}
    group by 1
),

payments_agg as (
    select
        order_id,
        SUM(payment_value)                          as total_payment,
        COUNT(distinct payment_method)              as payment_method_count,
        -- Lấy payment method có giá trị cao nhất (dùng arg_max vì DuckDB không support FIRST...ORDER BY)
        arg_max(payment_method, payment_value)      as primary_payment_method,
        MAX(payment_installments)                   as max_installments
    from {{ ref('stg_olist__payments') }}
    group by 1
),

customers as (select * from {{ ref('stg_olist__customers') }})

select
    o.order_id,
    o.customer_id,
    c.state_code                        as customer_state,
    o.order_status,
    o.purchased_at,
    o.approved_at,
    o.shipped_at,
    o.delivered_at,
    o.estimated_delivery_at,
    COALESCE(i.item_count, 0)           as item_count,
    COALESCE(i.items_subtotal, 0)       as items_subtotal,
    COALESCE(i.total_freight, 0)        as total_freight,
    COALESCE(i.order_revenue, 0)        as order_revenue,
    p.total_payment,
    p.primary_payment_method,
    p.max_installments
from orders o
left join items_agg i    using (order_id)
left join payments_agg p using (order_id)
left join customers c    using (customer_id)
