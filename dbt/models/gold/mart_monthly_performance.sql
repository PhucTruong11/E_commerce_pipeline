-- Grain: month x market x segment (preserves NULL/unknown market and segment buckets).
-- Reports line_count (not orders); profit_margin uses ratio-of-sums only when money is complete.
select
    cast(date_trunc('month', order_date) as date) as month,
    market,
    segment,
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
group by 1, 2, 3
