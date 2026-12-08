select
    t.transaction_id,
    t.account_id,
    a.customer_id,
    t.transaction_date,
    date_trunc(t.transaction_date, month) as transaction_month,
    t.transaction_type,
    t.amount,
    t.signed_amount,
    {{ amount_bucket('t.amount') }} as amount_bucket
from {{ ref('stg_transactions') }} as t
join {{ ref('stg_accounts') }} as a
    on t.account_id = a.account_id
