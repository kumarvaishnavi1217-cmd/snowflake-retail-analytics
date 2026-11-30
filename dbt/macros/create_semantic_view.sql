{# Governed metric layer: Snowflake semantic view over the star schema.
   Run after `dbt build`:  dbt run-operation create_semantic_view
   REPORTER (BI tools, the MCP agent) queries metrics by name instead of writing joins. #}
{% macro create_semantic_view() %}
{% set sql %}
create or replace semantic view RETAIL.MARTS.SV_RETAIL_SALES
  tables (
    lines     as RETAIL.MARTS.FCT_ORDER_LINES primary key (order_line_id) comment = 'Invoice lines',
    customers as RETAIL.MARTS.DIM_CUSTOMER    primary key (customer_id)   comment = 'Registered customers',
    dates     as RETAIL.MARTS.DIM_DATE        primary key (date_day)      comment = 'Calendar',
    products  as RETAIL.MARTS.DIM_PRODUCT     primary key (product_sk)    comment = 'Product versions (SCD2)'
  )
  relationships (
    lines_to_customers as lines (customer_id) references customers,
    lines_to_dates     as lines (invoice_date) references dates,
    lines_to_products  as lines (product_sk)  references products
  )
  facts (
    lines.line_value      as line_amount,
    lines.gross_value     as gross_amount,
    lines.cancelled_value as cancelled_amount,
    lines.units           as iff(is_cancellation, 0, quantity)
  )
  dimensions (
    dates.month          as month_start  comment = 'Calendar month (first day of month)',
    dates.year           as year         comment = 'Calendar year',
    dates.quarter        as quarter      comment = 'Calendar quarter, e.g. Q4',
    dates.weekday        as day_name     comment = 'Day of week',
    lines.country        as country      comment = 'Shipping country of the invoice',
    lines.line_type      as line_type    comment = 'product or non_product (fees, postage, adjustments)',
    customers.cohort_month as cohort_month comment = 'Month of the customer''s first order',
    products.product     as description  comment = 'Product description (version valid at invoice time)'
  )
  metrics (
    lines.net_revenue       as sum(lines.line_value)      comment = 'Revenue after cancellations (GBP)',
    lines.gross_revenue     as sum(lines.gross_value)     comment = 'Revenue before cancellations (GBP)',
    lines.cancelled_revenue as sum(lines.cancelled_value) comment = 'Value of cancelled lines (GBP)',
    lines.units_sold        as sum(lines.units)       comment = 'Units sold, excluding cancellations',
    lines.orders            as count(distinct order_invoice_no) comment = 'Number of orders (invoices), excluding cancellations',
    lines.customers         as count(distinct customer_id) comment = 'Distinct registered customers',
    lines.avg_order_value   as div0(sum(lines.gross_value), count(distinct order_invoice_no)) comment = 'Gross revenue per order (GBP)',
    lines.cancellation_rate as div0(sum(lines.cancelled_value), sum(lines.gross_value)) comment = 'Cancelled value / gross value'
  )
  comment = 'Retail sales metrics (UCI Online Retail II). Owned by dbt project retail.'
{% endset %}
{% do run_query(sql) %}
{% do log("semantic view RETAIL.MARTS.SV_RETAIL_SALES created", info=True) %}
{% endmacro %}
