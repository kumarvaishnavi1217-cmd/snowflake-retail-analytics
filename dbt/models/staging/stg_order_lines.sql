-- Typed, cleaned invoice lines. One row per delivered line, minus the December 2010 overlap.
--   * the source workbook delivers 2010-12-01..09 in BOTH sheets: keep each invoice from the earlier extract only
--   * exact duplicate lines are kept but flagged (is_exact_duplicate), so the fact table can drop them visibly
--   * stock codes that are not 5-digit product codes are fees / postage / manual adjustments (line_type)
with src as (
    select * from {{ source('raw', 'order_lines') }}
),

typed as (
    select
        trim(invoice)                                         as invoice_no,
        upper(trim(stock_code))                               as stock_code,
        nullif(trim(description), '')                         as description,
        try_to_number(quantity)                               as quantity,
        try_to_timestamp_ntz(invoice_date)                    as invoice_ts,
        try_to_decimal(price, 12, 3)                          as unit_price,
        to_varchar(try_to_number(customer_id))                as customer_id,  -- '13085.0' -> '13085'
        nullif(trim(country), '')                             as country,
        source_extract,
        _source_file,
        _file_row_number,
        _batch_month,
        _loaded_at
    from src
),

deoverlapped as (
    select *
    from typed
    qualify source_extract = min(source_extract) over (partition by invoice_no)
)

select
    md5(source_extract || '|' || _batch_month || '|' || _file_row_number) as order_line_id,
    invoice_no,
    invoice_ts,
    invoice_ts::date                                          as invoice_date,
    customer_id,
    country,
    stock_code,
    description,
    quantity,
    unit_price,
    round(quantity * unit_price, 2)                           as line_amount,
    startswith(invoice_no, 'C')                               as is_cancellation,
    iff(regexp_like(stock_code, '{{ var("product_code_regex") }}'), 'product', 'non_product') as line_type,
    row_number() over (
        partition by invoice_no, stock_code, description, quantity, invoice_ts, unit_price, customer_id
        order by _file_row_number
    ) > 1                                                     as is_exact_duplicate,
    source_extract,
    _batch_month                                              as batch_month,
    _loaded_at                                                as loaded_at
from deoverlapped
