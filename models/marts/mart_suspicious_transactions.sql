with scored as (
    select
        *,
        avg(amount) over (partition by account_id) as account_avg_amount
    from {{ ref('fct_transactions') }}
)

select
    transaction_id,
    account_id,
    customer_id,
    transaction_date,
    transaction_type,
    amount,
    round(account_avg_amount, 2) as account_avg_amount,
    round(amount / account_avg_amount, 1) as multiple_of_avg
from scored
where amount >= 10000
   or amount > 5 * account_avg_amount
