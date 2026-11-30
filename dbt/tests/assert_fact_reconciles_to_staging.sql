-- The incremental fact must hold every non-duplicate staging line of every month, with identical revenue.
-- Catches months dropped or double-inserted by incremental runs and backfills.
with stg as (
    select batch_month, count(*) as n, sum(line_amount) as amount
    from {{ ref('stg_order_lines') }} where not is_exact_duplicate group by 1
),
fct as (
    select batch_month, count(*) as n, sum(line_amount) as amount
    from {{ ref('fct_order_lines') }} group by 1
)
select *
from stg full outer join fct using (batch_month)
where stg.n is distinct from fct.n
   or abs(coalesce(stg.amount, 0) - coalesce(fct.amount, 0)) > 0.005
