{# Use the configured schema name as-is (STAGING, SNAPSHOTS, MARTS) instead of dbt's <target>_<custom> default:
   the schemas, and the grants on them, are owned by Terraform. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim | upper }}
{%- endmacro %}
