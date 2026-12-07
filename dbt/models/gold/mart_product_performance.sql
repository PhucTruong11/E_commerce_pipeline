-- Grain: month x product_code (preserves unknown product buckets with NULL labels).
-- Never merges distinct product_codes by product_name; guards profit_margin on missing money or zero sales.
select
    cast(date_trunc('month', order_date) as date) as month,
    product_code,
    product_name,
    category,
    subcategory,
    cast(count(*) as bigint) as line_count,
    cast(sum(quantity) as bigint) as quantity,
    cast(sum(sales) as decimal(38,2)) as sales,
    cast(sum(profit) as decimal(38,2)) as profit,
    cast(count(*) - count(sales) as bigint) as missing_sales_lines,
    cast(count(*) - count(profit) as bigint) as missing_profit_lines,
    case
        when count(sales) = count(*) and count(profit) = count(*)
            then {{ safe_ratio('sum(profit)', 'sum(sales)') }}
        else null
    end as profit_margin,
    min(_extraction_id) as _extraction_id,
    max(_extracted_at) as _extracted_at
from {{ ref('fct_order_lines') }}
group by 1, 2, 3, 4, 5
