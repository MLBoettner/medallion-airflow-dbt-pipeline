-- depends_on: {{ ref('silver_orders') }}

select
    order_id,
    amount
from {{ ref('silver_orders') }}
where amount < 0
