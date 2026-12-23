select refund_id, order_id, cast(amount_cents as bigint) as amount_cents
from {{ source('raw', 'refunds') }}
