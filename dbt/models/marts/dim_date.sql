-- Calendar covering the full source period.
with days as (
    select dateadd(day, seq4(), '2009-12-01'::date) as date_day
    from table(generator(rowcount => 761))   -- 2009-12-01 .. 2011-12-31
)
select
    date_day,
    date_trunc('month', date_day)           as month_start,
    year(date_day)                          as year,
    'Q' || quarter(date_day)                as quarter,
    monthname(date_day)                     as month_name,
    weekiso(date_day)                       as iso_week,
    dayname(date_day)                       as day_name,
    dayofweekiso(date_day) in (6, 7)        as is_weekend
from days
