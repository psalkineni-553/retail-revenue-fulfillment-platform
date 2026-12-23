-- DuckDB and Snowflake: use the same grain and USD cents throughout.

-- 1. Cohort net receipts with a running total.
select order_date, net_receipts_cents,
 sum(net_receipts_cents) over (order by order_date rows unbounded preceding) as running_receipts_cents
from analytics.daily_revenue order by order_date;

-- 2. Day-over-day net receipts change, avoiding divide-by-zero.
with daily as (
 select *, lag(net_receipts_cents) over (order by order_date) as previous_receipts_cents
 from analytics.daily_revenue
)
select order_date, net_receipts_cents,
 1.0 * (net_receipts_cents-previous_receipts_cents)/nullif(previous_receipts_cents,0) as growth_rate
from daily order by order_date;

-- 3. Cancellation and late delivery have different denominators.
select order_date, 1.0*cancelled_orders/nullif(orders,0) as cancellation_rate,
 1.0*late_deliveries/nullif(delivered_orders,0) as late_delivery_rate
from analytics.daily_revenue order by order_date;

-- 4. Repeat customers: observed customer base, not all registered customers.
select count(*) as observed_customers,
 sum(case when order_count>1 then 1 else 0 end) as repeat_customers,
 1.0*sum(case when order_count>1 then 1 else 0 end)/nullif(count(*),0) as repeat_customer_rate
from analytics.dim_customers;

-- 5. Customers with the highest net receipts, with stable tie ordering.
select customer_id, order_count, lifetime_net_receipts_cents,
 row_number() over(order by lifetime_net_receipts_cents desc,customer_id) as customer_rank
from analytics.dim_customers order by customer_rank limit 10;
