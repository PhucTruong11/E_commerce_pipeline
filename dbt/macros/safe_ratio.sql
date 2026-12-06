{% macro safe_ratio(numerator, denominator) -%}
    ({{ numerator }}) / NULLIF(({{ denominator }}), 0)
{%- endmacro %}
