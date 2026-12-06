{% macro normalize_label(expression) -%}
    NULLIF(trim({{ expression }}), '')
{%- endmacro %}