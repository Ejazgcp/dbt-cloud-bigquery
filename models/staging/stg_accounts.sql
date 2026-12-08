select
    account_id,
    customer_id,
    account_type,
    status as account_status,
    opened_date
from {{ source('banking_raw', 'accounts') }}
