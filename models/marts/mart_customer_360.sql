select
    c.customer_id,
    c.full_name,
    c.segment,
    c.city,
    c.joined_date,
    count(b.account_id) as account_count,
    coalesce(sum(b.balance), 0) as total_balance,
    coalesce(sum(b.transaction_count), 0) as transaction_count,
    max(b.last_transaction_date) as last_transaction_date
from {{ ref('stg_customers') }} as c
left join {{ ref('int_account_balances') }} as b
    on c.customer_id = b.customer_id
group by 1, 2, 3, 4, 5
