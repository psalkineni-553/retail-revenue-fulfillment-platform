select order_id, customer_id, cast(order_date as date) as order_date,
 status, cast(amount_cents as bigint) as amount_cents,
 cast(promised_date as date) as promised_date,
 cast(delivered_date as date) as delivered_date,
 cast(updated_at as timestamp) as updated_at
from {{ source('raw', 'orders') }}
