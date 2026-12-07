{% macro normalize_label(expression) -%}
    nullif(trim({{ expression }}), '')
{%- endmacro %}
