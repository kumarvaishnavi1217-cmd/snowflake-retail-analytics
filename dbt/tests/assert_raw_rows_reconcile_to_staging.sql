-- Every raw row is accounted for: staging = raw - rows dropped by the documented overlap rule.
-- The overlap is computed straight from RAW (independently of the staging SQL).
with raw_rows as (
    select _batch_month as batch_month, count(*) as n from {{ source('raw', 'order_lines') }} group by 1
),
overlap as (
    select r._batch_month as batch_month, count(*) as n
    from {{ source('raw', 'order_lines') }} r
    where r.source_extract = 'Year 2010-2011'
      and r.invoice in (select invoice from {{ source('raw', 'order_lines') }} where source_extract = 'Year 2009-2010')
    group by 1
),
stg as (
    select batch_month, count(*) as n from {{ ref('stg_order_lines') }} group by 1
)
select r.batch_month, r.n as raw_rows, coalesce(o.n, 0) as overlap_rows, s.n as staging_rows
from raw_rows r
left join overlap o using (batch_month)
left join stg s using (batch_month)
where r.n - coalesce(o.n, 0) != coalesce(s.n, -1)
