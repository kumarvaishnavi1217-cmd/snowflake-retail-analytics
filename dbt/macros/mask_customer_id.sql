{# Post-hook: attach the Terraform-managed masking policy to a customer_id column. #}
{% macro mask_customer_id(column='customer_id') -%}
    alter table {{ this }} modify column {{ column }}
        set masking policy RETAIL.GOVERNANCE.MP_CUSTOMER_ID force
{%- endmacro %}
