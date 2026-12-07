{% test unique_combination(model, column_names) %}
{% if not column_names %}
    {{ exceptions.raise_compiler_error("unique_combination requires a non-empty column_names list") }}
{% endif %}
{% set fields = [] %}
{% for name in column_names %}
    {% do fields.append(adapter.quote(name)) %}
{% endfor %}
select
    {{ fields | join(', ') }},
    count(*) as records_n
from {{ model }}
group by {{ fields | join(', ') }}
having count(*) > 1
{% endtest %}
