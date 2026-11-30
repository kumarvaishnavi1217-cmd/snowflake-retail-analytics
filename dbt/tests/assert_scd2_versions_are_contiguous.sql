-- SCD2 integrity: per product, versions do not overlap or leave gaps, and exactly one version is current.
with v as (
    select stock_code, valid_from, valid_to, is_current,
           lead(valid_from) over (partition by stock_code order by valid_from) as next_from
    from {{ ref('dim_product') }}
),
gaps as (
    select stock_code, 'gap or overlap' as problem from v where next_from is not null and next_from != valid_to
),
currents as (
    select stock_code, 'current versions = ' || count_if(is_current) as problem
    from v group by stock_code having count_if(is_current) != 1
)
select * from gaps union all select * from currents
