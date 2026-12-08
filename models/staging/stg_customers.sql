select
    customer_id,
    full_name,
    segment,
    city,
    joined_date
from {{ source('banking_raw', 'customers') }}
