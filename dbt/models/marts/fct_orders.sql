-- Aggregate each one-to-many source before joining to prevent fanout.
with payments as (
 select order_id, sum(amount_cents) as collected_cents
 from {{ ref('stg_payments') }} group by order_id
), refunds as (
 select order_id, sum(amount_cents) as refunded_cents
 from {{ ref('stg_refunds') }} group by order_id
)
select o.*, coalesce(p.collected_cents, 0) as collected_cents,
 coalesce(r.refunded_cents, 0) as refunded_cents,
 coalesce(p.collected_cents, 0) - coalesce(r.refunded_cents, 0) as net_receipts_cents,
 case when o.delivered_date > o.promised_date then 1 else 0 end as late_delivery,
 case when o.status = 'delivered' then 1 else 0 end as delivered_order
from {{ ref('stg_orders') }} o
left join payments p on o.order_id = p.order_id
left join refunds r on o.order_id = r.order_id
