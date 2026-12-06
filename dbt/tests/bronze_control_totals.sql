{% set controls = [('customer', 'annual_income'), ('ecom_sales', 'quantity'),
                   ('ecom_sales', 'sales'), ('ecom_sales', 'profit')] %}
{% for table, column in controls %}
select '{{ table }}.{{ column }}' as control
where (select sum({{ column }}) from {{ ref('bronze_' ~ table) }})
          is distinct from (select sum({{ column }}) from {{ source('raw', table) }})
   or (select count(*) filter (where {{ column }} is null) from {{ ref('bronze_' ~ table) }})
          is distinct from (select count(*) filter (where {{ column }} is null) from {{ source('raw', table) }})
{% if not loop.last %}union all{% endif %}
{% endfor %}
