{% test same_projection_as(model, compare_model, column_names) %}
{% if not column_names %}
    {{ exceptions.raise_compiler_error("same_projection_as requires a non-empty column_names list") }}
{% endif %}
{% set fields = [] %}
{% for name in column_names %}
    {% do fields.append(adapter.quote(name)) %}
{% endfor %}
{% set projection = fields | join(', ') %}
with extra_rows as (
    select {{ projection }} from {{ model }}
    except all
    select {{ projection }} from {{ compare_model }}
), missing_rows as (
    select {{ projection }} from {{ compare_model }}
    except all
    select {{ projection }} from {{ model }}
)
select 'extra' as direction, count(*) as mismatched_rows from extra_rows having count(*) > 0
union all
select 'missing', count(*) from missing_rows having count(*) > 0
{% endtest %}
