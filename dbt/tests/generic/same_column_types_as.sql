{% test same_column_types_as(model, compare_model) %}
with model_columns as (
    select ordinal_position, column_name, data_type, numeric_precision, numeric_scale, datetime_precision
    from information_schema.columns
    where table_catalog = '{{ model.database }}' and table_schema = '{{ model.schema }}' and table_name = '{{ model.identifier }}'
), source_columns as (
    select ordinal_position, column_name, data_type, numeric_precision, numeric_scale, datetime_precision
    from information_schema.columns
    where table_catalog = '{{ compare_model.database }}' and table_schema = '{{ compare_model.schema }}' and table_name = '{{ compare_model.identifier }}'
), differences as (
    (select * from model_columns except all select * from source_columns)
    union all
    (select * from source_columns except all select * from model_columns)
)
select count(*) as mismatched_columns from differences having count(*) > 0
{% endtest %}
