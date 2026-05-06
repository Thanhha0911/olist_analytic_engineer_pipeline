-- int_order_lifecycle.sql
-- Business purpose: Reconstruct stage transitions từ timestamps để phân tích bottleneck
-- trong order fulfillment process.
-- approval_time: seller response time (purchase → approved)
-- handling_time: warehouse/seller packing time (approved → shipped)
-- transit_time: carrier performance (shipped → delivered)
-- total_fulfillment_time: end-to-end (purchase → delivered)

select
    order_id,
    customer_id,
    customer_state,
    order_status,
    purchased_at,
    approved_at,
    shipped_at,
    delivered_at,
    estimated_delivery_at,

    -- Stage durations (in hours)
    datediff('hour', purchased_at, approved_at)      as approval_hours,
    datediff('hour', approved_at, shipped_at)        as handling_hours,
    datediff('hour', shipped_at, delivered_at)       as transit_hours,
    datediff('hour', purchased_at, delivered_at)     as total_fulfillment_hours,

    -- Delivery performance vs SLA
    datediff('day', estimated_delivery_at, delivered_at) as delay_days,

    -- Delivery status bucket:
    -- Negative delay = early, 0 = on_time, small positive = slightly_late, large = significantly_late
    CASE
        WHEN delivered_at IS NULL                                            THEN 'not_delivered'
        WHEN delivered_at <= estimated_delivery_at                           THEN 'on_time'
        WHEN datediff('day', estimated_delivery_at, delivered_at) <= 3      THEN 'slightly_late'
        ELSE 'significantly_late'
    END as delivery_status

from {{ ref('int_orders_enriched') }}
