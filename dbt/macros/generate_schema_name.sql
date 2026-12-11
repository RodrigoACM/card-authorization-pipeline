{#- Use the configured schema name as is (silver, reference), without the
    target schema prefix that dbt adds by default. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
