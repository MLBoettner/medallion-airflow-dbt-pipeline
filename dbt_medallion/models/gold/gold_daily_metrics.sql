-- depends_on: {{ ref('silver_orders') }}

with orders as (
    select * from {{ ref('silver_orders') }}
)

select
    order_date,
    count(distinct customer_id) as unique_customers,
    sum(case when status = 'placed' then amount else 0 end) as total_revenue,
    sum(case when status = 'cancelled' then amount else 0 end) as cancelled_amount,
    count(*) as total_orders
from orders
group by order_date
