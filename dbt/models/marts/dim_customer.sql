{{ config(post_hook=["{{ mask_customer_id() }}"]) }}
-- One row per registered customer (guest checkouts have no customer_id).
with country_rank as (
    select customer_id, country
    from {{ ref('stg_order_lines') }}
    where customer_id is not null and not is_exact_duplicate
    group by customer_id, country
    qualify row_number() over (partition by customer_id order by count(*) desc, country) = 1
)

select
    customer_id,
    any_value(c.country)                                           as primary_country,
    min(invoice_date)                                              as first_order_date,
    date_trunc('month', min(invoice_date))                         as cohort_month,
    count(distinct iff(is_cancellation, null, invoice_no))         as lifetime_orders,
    sum(line_amount)                                               as lifetime_net_revenue
from {{ ref('stg_order_lines') }} s
join country_rank c using (customer_id)
where s.customer_id is not null
  and not s.is_exact_duplicate
group by customer_id
