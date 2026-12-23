with source_totals as (
 select (select coalesce(sum(amount_cents), 0) from {{ ref('stg_payments') }})
 - (select coalesce(sum(amount_cents), 0) from {{ ref('stg_refunds') }}) as expected
), mart_totals as (
 select coalesce(sum(net_receipts_cents), 0) as actual from {{ ref('fct_orders') }}
)
select * from source_totals cross join mart_totals where expected <> actual
