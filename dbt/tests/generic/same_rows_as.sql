{% test same_rows_as(model, compare_model) %}
with extra_rows as (
    select * from {{ model }}
    except all
    select * from {{ compare_model }}
), missing_rows as (
    select * from {{ compare_model }}
    except all
    select * from {{ model }}
)
select 'extra' as direction, count(*) as mismatched_rows from extra_rows having count(*) > 0
union all
select 'missing', count(*) from missing_rows having count(*) > 0
{% endtest %}
