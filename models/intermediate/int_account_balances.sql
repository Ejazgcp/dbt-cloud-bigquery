select
    a.account_id,
    a.customer_id,
    a.account_type,
    a.account_status,
    coalesce(sum(t.signed_amount), 0) as balance,
    count(t.transaction_id) as transaction_count,
    max(t.transaction_date) as last_transaction_date
from {{ ref('stg_accounts') }} as a
left join {{ ref('stg_transactions') }} as t
    on a.account_id = t.account_id
group by 1, 2, 3, 4
