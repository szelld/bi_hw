select
    order_id,
    payment_sequential::int             as payment_sequential,
    payment_type,
    payment_installments::int           as payment_installments,
    payment_value::numeric(12, 2)       as payment_value,
    _loaded_at,
    _replay_day
from {{ source('raw', 'order_payments') }}
where payment_value::numeric >= 0
