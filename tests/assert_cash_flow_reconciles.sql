select
    f.total_signed,
    m.total_net
from (select sum(signed_amount) as total_signed from {{ ref('fct_transactions') }}) as f
cross join (select sum(net_cash_flow) as total_net from {{ ref('mart_monthly_cash_flow') }}) as m
where abs(f.total_signed - m.total_net) > 0.01
