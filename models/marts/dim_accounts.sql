select
    a.account_id,
    a.customer_id,
    c.full_name,
    c.segment,
    c.city,
    a.account_type,
    a.account_status,
    a.opened_date
from {{ ref('stg_accounts') }} as a
join {{ ref('stg_customers') }} as c
    on a.customer_id = c.customer_id
