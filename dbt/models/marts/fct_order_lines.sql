{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='batch_month',
    on_schema_change='fail',
    cluster_by=['invoice_date'],
    post_hook=["{{ mask_customer_id() }}"]
) }}
-- Grain: one invoice line. Incremental by month: a re-loaded month is deleted and re-inserted as a whole,
-- so retries and backfills are idempotent. Exact duplicate lines are excluded here (counted in staging).
with lines as (
    select *
    from {{ ref('stg_order_lines') }}
    where not is_exact_duplicate
    {% if is_incremental() %}
      and batch_month in (
          select distinct batch_month from {{ ref('stg_order_lines') }}
          where loaded_at > (select coalesce(max(loaded_at), '1900-01-01'::timestamp_ltz) from {{ this }})
      )
    {% endif %}
)

select
    l.order_line_id,
    l.invoice_no,
    l.invoice_ts,
    l.invoice_date,
    l.batch_month,
    l.customer_id,
    l.country,
    l.stock_code,
    p.product_sk,
    l.line_type,
    l.is_cancellation,
    iff(l.is_cancellation, null, l.invoice_no)   as order_invoice_no,  -- counts orders, not cancellations
    l.quantity,
    l.unit_price,
    l.line_amount,
    iff(l.is_cancellation, 0, l.line_amount)     as gross_amount,
    iff(l.is_cancellation, -l.line_amount, 0)    as cancelled_amount,
    l.loaded_at
from lines l
left join {{ ref('dim_product') }} p
  on l.stock_code = p.stock_code
 and l.invoice_ts >= p.valid_from
 and l.invoice_ts <  p.valid_to
