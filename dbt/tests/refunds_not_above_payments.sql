select * from {{ ref('fct_orders') }}
where refunded_cents > collected_cents or net_receipts_cents < 0
