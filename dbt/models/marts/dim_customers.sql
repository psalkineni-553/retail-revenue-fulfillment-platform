select customer_id, min(order_date) as first_order_date,
 max(order_date) as latest_order_date, count(*) as order_count,
 sum(net_receipts_cents) as lifetime_net_receipts_cents
from {{ ref('fct_orders') }} group by customer_id
