-- int_delivery_sla.sql
-- Business purpose: Cung cấp features cho ML model dự đoán delivery delay.
-- Bao gồm: seller info, product metrics, route info, historical seller performance.
-- QUAN TRỌNG: seller_historical_delay_rate tính TRƯỚC order date để tránh data leakage.
-- Chỉ lấy orders đã delivered để train/evaluate ML model.

with lifecycle as (
    select * from {{ ref('int_order_lifecycle') }}
),

items as (
    select * from {{ ref('stg_olist__order_items') }}
),

sellers as (
    select * from {{ ref('stg_olist__sellers') }}
),

products as (
    select * from {{ ref('stg_olist__products') }}
),

-- Product features aggregated per order
product_features as (
    select
        i.order_id,
        SUM(p.weight_g)            as total_weight_g,
        SUM(p.volume_cm3)          as total_volume_cm3,
        COUNT(distinct p.category_name) as category_count
    from items i
    left join products p using (product_id)
    group by 1
),

-- Pick the primary seller per order (highest-value item's seller)
seller_features as (
    select distinct on (order_id)
        i.order_id,
        i.seller_id,
        s.state_code as seller_state
    from items i
    left join sellers s using (seller_id)
    order by i.order_id, i.item_price desc
),

-- Historical seller delay rate calculated STRICTLY BEFORE current order date
-- to prevent data leakage into ML features.
seller_history as (
    select
        sf.seller_id,
        l.order_id                                                         as current_order_id,
        AVG(
            CASE WHEN l2.delivery_status != 'on_time' THEN 1.0 ELSE 0.0 END
        )                                                                  as seller_historical_delay_rate
    from seller_features sf
    join lifecycle l          on sf.order_id = l.order_id
    -- join only PAST orders of same seller
    left join seller_features sf2 on sf.seller_id = sf2.seller_id
                                  and sf2.order_id != l.order_id
    left join lifecycle l2    on sf2.order_id = l2.order_id
                              and l2.purchased_at < l.purchased_at   -- only historical
                              and l2.delivered_at is not null
    group by sf.seller_id, l.order_id
)

select
    l.order_id,
    l.purchased_at,
    EXTRACT(dayofweek FROM l.purchased_at)  as purchase_day_of_week,
    EXTRACT(month      FROM l.purchased_at) as purchase_month,
    sf.seller_state,
    l.customer_state,
    pf.total_weight_g,
    pf.total_volume_cm3,
    pf.category_count,
    sh.seller_historical_delay_rate,
    l.delay_days,
    CASE WHEN l.delay_days > 0 THEN 1 ELSE 0 END as is_delayed,   -- target variable
    l.delivery_status

from lifecycle l
left join product_features pf  using (order_id)
left join seller_features sf   using (order_id)
left join seller_history sh    on l.order_id = sh.current_order_id
                               and sf.seller_id = sh.seller_id
where l.delivered_at is not null   -- only delivered orders for ML training
