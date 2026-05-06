-- mart_customer_cohorts.sql
-- Business purpose: Monthly cohort retention analysis.
-- cohort_month: tháng đầu tiên customer mua hàng (dùng customer_unique_id để track cùng 1 người).
-- activity_month: các tháng tiếp theo customer có đơn hàng.
-- retention_rate: % customers trong cohort quay lại mua ở activity_month.
-- Lưu ý: tháng 0 (cohort_month = activity_month) luôn = 100%.

with customer_orders as (
    select
        c.customer_unique_id,
        date_trunc('month', f.purchased_at) as order_month,
        f.order_id
    from {{ ref('mart_finance') }} f
    join {{ ref('stg_olist__customers') }} c using (customer_id)
    where f.order_status = 'delivered'
),

cohorts as (
    select
        customer_unique_id,
        MIN(order_month) as cohort_month
    from customer_orders
    group by 1
),

cohort_activity as (
    select
        c.cohort_month,
        co.order_month                                       as activity_month,
        COUNT(distinct co.customer_unique_id)               as active_customers,
        datediff('month', c.cohort_month, co.order_month)   as months_since_cohort
    from cohorts c
    join customer_orders co using (customer_unique_id)
    group by 1, 2, 4
),

cohort_sizes as (
    select
        cohort_month,
        COUNT(distinct customer_unique_id) as cohort_size
    from cohorts
    group by 1
)

select
    ca.cohort_month,
    ca.activity_month,
    ca.months_since_cohort,
    ca.active_customers,
    cs.cohort_size,
    ROUND(ca.active_customers * 100.0 / cs.cohort_size, 2) as retention_rate
from cohort_activity ca
join cohort_sizes cs using (cohort_month)
order by 1, 3
