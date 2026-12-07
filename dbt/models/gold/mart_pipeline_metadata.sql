-- Grain: extraction_id. Pipeline freshness, date coverage, and build timestamp metadata.
-- Keeps source_snapshot_at distinct from dbt built_at.
select
    _extraction_id as extraction_id,
    max(_extracted_at) as source_snapshot_at,
    min(order_date) as min_order_date,
    max(order_date) as max_order_date,
    cast(count(*) as bigint) as sales_line_count,
    cast(count(distinct order_id) as bigint) as distinct_order_count,
    cast(current_timestamp as timestamp with time zone) as built_at
from {{ ref('fct_order_lines') }}
group by _extraction_id
