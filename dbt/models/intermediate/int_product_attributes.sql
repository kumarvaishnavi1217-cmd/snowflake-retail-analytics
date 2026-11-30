-- Current attributes of every product, as of the latest month it sold in. Input to the SCD2 snapshot.
-- Each attribute is the most frequent value in that month; ties are broken by the value itself, so the result
-- is deterministic. (MODE() breaks ties arbitrarily, which made re-runs on unchanged data emit fake versions.)
with sold as (
    select *
    from {{ ref('stg_order_lines') }}
    where line_type = 'product'
      and not is_cancellation
      and not is_exact_duplicate
      and quantity > 0
      and unit_price > 0
),

latest as (
    select stock_code, max(batch_month) as batch_month, max(invoice_ts) as last_seen_ts
    from sold
    group by stock_code
),

in_latest_month as (
    select s.*
    from sold s
    join latest l on s.stock_code = l.stock_code and s.batch_month = l.batch_month
),

top_description as (
    select stock_code, description
    from in_latest_month
    where description is not null
    group by stock_code, description
    qualify row_number() over (partition by stock_code order by count(*) desc, description) = 1
),

top_price as (
    select stock_code, unit_price as list_price
    from in_latest_month
    group by stock_code, unit_price
    qualify row_number() over (partition by stock_code order by count(*) desc, unit_price desc) = 1
)

select
    l.stock_code,
    d.description,
    p.list_price,
    l.last_seen_ts
from latest l
left join top_description d on l.stock_code = d.stock_code
left join top_price p on l.stock_code = p.stock_code
