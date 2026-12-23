select * from {{ ref('fct_orders') }}
where status <> 'cancelled' and collected_cents <> amount_cents
