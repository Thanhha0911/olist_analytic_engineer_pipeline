-- mart_finance.sql
-- Performance note: Dùng incremental model vì:
-- 1. Dataset có 99K orders trải dài 2 năm — full refresh tốn thời gian không cần thiết
-- 2. Orders không bao giờ update retroactively sau khi delivered
-- 3. unique_key = order_id đảm bảo idempotency khi chạy lại

{{
    config(
        materialized='incremental',
        unique_key='order_id',
        on_schema_change='append_new_columns'
    )
}}

select
    order_id,
    customer_id,
    customer_state,
    primary_payment_method,
    max_installments,
    purchased_at,
    date_trunc('month', purchased_at)  as purchase_month,
    item_count,
    items_subtotal,
    total_freight,
    order_revenue,
    total_payment,
    order_status
from {{ ref('int_orders_enriched') }}
where order_status in ('delivered', 'shipped', 'invoiced')

{% if is_incremental() %}
    and purchased_at > (select max(purchased_at) from {{ this }})
{% endif %}
