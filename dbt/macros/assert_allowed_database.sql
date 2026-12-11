{% macro assert_allowed_database() %}
  {% if target.dbname not in var('allowed_databases') %}
    {{ exceptions.raise_compiler_error(
        "Refusing to run against database '" ~ target.dbname ~ "'. Allowed: "
        ~ var('allowed_databases') | join(', ')
    ) }}
  {% endif %}
  select 1
{% endmacro %}
