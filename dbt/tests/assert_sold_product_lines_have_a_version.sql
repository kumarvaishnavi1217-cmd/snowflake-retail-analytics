-- Every positive product sale must resolve to a product version (as-of join coverage).
select order_line_id, stock_code, invoice_ts
from {{ ref('fct_order_lines') }}
where line_type = 'product' and not is_cancellation and quantity > 0 and unit_price > 0
  and product_sk is null
