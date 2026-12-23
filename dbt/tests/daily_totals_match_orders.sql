with daily as (
 select coalesce(sum(net_receipts_cents),0) as receipts, coalesce(sum(orders),0) as orders
 from {{ ref('daily_revenue') }}
), facts as (
 select coalesce(sum(net_receipts_cents),0) as receipts, count(*) as orders
 from {{ ref('fct_orders') }}
)
select * from daily cross join facts
where daily.receipts <> facts.receipts or daily.orders <> facts.orders
