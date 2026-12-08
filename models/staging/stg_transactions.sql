select
    transaction_id,
    account_id,
    transaction_date,
    transaction_type,
    amount,
    case
        when transaction_type = 'deposit' then amount
        else -amount
    end as signed_amount
from {{ source('banking_raw', 'transactions') }}
