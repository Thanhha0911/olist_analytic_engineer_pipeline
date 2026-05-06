-- mart_operations_fulfillment.sql
-- Performance note: Dùng incremental model vì:
-- 1. Fulfillment data append-only theo thời gian — không cần recompute lịch sử
-- 2. Self-join trong int_delivery_sla rất tốn kém → incremental cắt giảm đáng kể khối lượng
-- 3. unique_key = order_id đảm bảo idempotency

{{
    config(
        materialized='incremental',
        unique_key='order_id',
        on_schema_change='append_new_columns'
    )
}}

with lifecycle as (
    select * from {{ ref('int_order_lifecycle') }}
),

sla as (
    select
        order_id,
        seller_state,
        total_weight_g,
        total_volume_cm3,
        seller_historical_delay_rate,
        is_delayed,
        purchase_day_of_week,
        purchase_month
    from {{ ref('int_delivery_sla') }}
)

select
    l.order_id,
    l.customer_id,
    l.customer_state,
    l.order_status,
    l.purchased_at,
    l.approved_at,
    l.shipped_at,
    l.delivered_at,
    l.estimated_delivery_at,
    l.approval_hours,
    l.handling_hours,
    l.transit_hours,
    l.total_fulfillment_hours,
    l.delay_days,
    l.delivery_status,
    s.seller_state,
    s.total_weight_g,
    s.total_volume_cm3,
    s.seller_historical_delay_rate,
    s.is_delayed,
    s.purchase_day_of_week,
    s.purchase_month

from lifecycle l
left join sla s using (order_id)

{% if is_incremental() %}
    where l.purchased_at > (select max(purchased_at) from {{ this }})
{% endif %}
