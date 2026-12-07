-- Grain: extraction_id. Dynamic data-quality coverage, overlap-safe unknown counts, and order-header conflict metrics.
with lines as (
    select
        order_id,
        order_date,
        customer_id,
        segment,
        region_code,
        sales,
        profit,
        discount,
        is_unknown_customer,
        is_unknown_product,
        is_unknown_region,
        _extraction_id,
        _extracted_at
    from {{ ref('fct_order_lines') }}
),
order_conflicts as (
    select
        _extraction_id as extraction_id,
        order_id,
        count(*) as line_count,
        (
            count(distinct customer_id) <> 1
            or count(distinct order_date) <> 1
            or count(distinct segment) <> 1
            or count(customer_id) <> count(*)
            or count(order_date) <> count(*)
            or count(segment) <> count(*)
        ) as has_order_header_conflict,
        (
            count(distinct region_code) <> 1
            or count(region_code) <> count(*)
        ) as has_region_conflict
    from lines
    group by _extraction_id, order_id
),
order_conflict_summary as (
    select
        extraction_id,
        cast(count(*) filter (where has_order_header_conflict) as bigint) as order_header_conflict_order_count,
        cast(coalesce(sum(line_count) filter (where has_order_header_conflict), 0) as bigint) as order_header_conflict_line_count,
        cast(count(*) filter (where has_region_conflict) as bigint) as order_region_conflict_order_count,
        cast(coalesce(sum(line_count) filter (where has_region_conflict), 0) as bigint) as order_region_conflict_line_count
    from order_conflicts
    group by extraction_id
),
line_summary as (
    select
        _extraction_id as extraction_id,
        _extracted_at,
        cast(count(*) as bigint) as sales_line_count,
        cast(count(distinct order_id) as bigint) as distinct_order_count,
        cast(count(*) filter (where is_unknown_customer) as bigint) as unknown_customer_line_count,
        cast(count(*) filter (where is_unknown_product) as bigint) as unknown_product_line_count,
        cast(count(*) filter (where is_unknown_region) as bigint) as unknown_region_line_count,
        cast(
            count(*) filter (where is_unknown_customer or is_unknown_product or is_unknown_region)
            as bigint
        ) as any_unknown_dimension_line_count,
        cast(count(*) - count(sales) as bigint) as missing_sales_line_count,
        cast(count(*) - count(profit) as bigint) as missing_profit_line_count,
        cast(count(*) - count(discount) as bigint) as missing_discount_line_count,
        case
            when count(*) filter (where is_unknown_customer or is_unknown_product or is_unknown_region) = 0
                then cast(0 as decimal(38,2))
            else cast(
                sum(sales) filter (where is_unknown_customer or is_unknown_product or is_unknown_region)
                as decimal(38,2)
            )
        end as unknown_sales_amount
    from lines
    group by _extraction_id, _extracted_at
)
select
    l.extraction_id,
    l.sales_line_count,
    l.distinct_order_count,
    l.unknown_customer_line_count,
    l.unknown_product_line_count,
    l.unknown_region_line_count,
    l.any_unknown_dimension_line_count,
    l.missing_sales_line_count,
    l.missing_profit_line_count,
    l.missing_discount_line_count,
    l.unknown_sales_amount,
    c.order_header_conflict_order_count,
    c.order_header_conflict_line_count,
    c.order_region_conflict_order_count,
    c.order_region_conflict_line_count,
    l._extracted_at
from line_summary l
inner join order_conflict_summary c
    on l.extraction_id = c.extraction_id
