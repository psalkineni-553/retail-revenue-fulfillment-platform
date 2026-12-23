select order_date, count(*) as orders,
 sum(case when status = 'cancelled' then 1 else 0 end) as cancelled_orders,
 sum(collected_cents) as collected_cents, sum(refunded_cents) as refunded_cents,
 sum(net_receipts_cents) as net_receipts_cents,
 sum(delivered_order) as delivered_orders, sum(late_delivery) as late_deliveries
from {{ ref('fct_orders') }} group by order_date
