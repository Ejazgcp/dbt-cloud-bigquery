select
    transaction_month,
    sum(case when signed_amount > 0 then signed_amount else 0 end) as inflow,
    sum(case when signed_amount < 0 then -signed_amount else 0 end) as outflow,
    sum(signed_amount) as net_cash_flow,
    count(*) as transaction_count
from {{ ref('fct_transactions') }}
group by 1
