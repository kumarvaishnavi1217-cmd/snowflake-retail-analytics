-- Product dimension, SCD type 2. The first version of each product is open-ended to the past, so every
-- historical line finds a version; later versions start when the description or list price changed.
select
    dbt_scd_id                                   as product_sk,
    stock_code,
    description,
    list_price,
    iff(row_number() over (partition by stock_code order by dbt_valid_from) = 1,
        '1900-01-01'::timestamp_ntz, dbt_valid_from) as valid_from,
    dbt_valid_to                                 as valid_to,
    dbt_valid_to = '9999-12-31'::timestamp_ntz   as is_current
from {{ ref('snap_product') }}
