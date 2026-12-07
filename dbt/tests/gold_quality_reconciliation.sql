-- Reconciles mart_data_quality, mart_pipeline_metadata, and Gold mart profit_margin/lineage guards
-- independently against raw sources and fct_order_lines without hardcoded baseline counts.
with dq as (
    select * from {{ ref('mart_data_quality') }}
),
meta as (
    select * from {{ ref('mart_pipeline_metadata') }}
),
raw_joined as (
    select
        s.row_id,
        s.order_id,
        s.order_date,
        s.customer_id,
        {{ normalize_label('s.segment') }} as segment,
        s.region_code,
        s.product_code,
        s.sales,
        s.discount,
        s.profit,
        s._extraction_id,
        s._extracted_at,
        (c.customer_id is null) as is_unknown_customer,
        (p.product_code is null) as is_unknown_product,
        (r.region_code is null) as is_unknown_region
    from {{ source('raw', 'ecom_sales') }} as s
    left join {{ source('raw', 'customer') }} as c
        on s.customer_id = c.customer_id
    left join {{ source('raw', 'product') }} as p
        on s.product_code = p.product_code
    left join {{ source('raw', 'region') }} as r
        on s.region_code = r.region_code
),
raw_order_checks as (
    select
        order_id,
        count(*) as order_line_count,
        (
            count(distinct customer_id) <> 1
            or count(distinct order_date) <> 1
            or count(distinct segment) <> 1
            or count(customer_id) <> count(*)
            or count(order_date) <> count(*)
            or count(segment) <> count(*)
        ) as has_header_conflict,
        (
            count(distinct region_code) <> 1
            or count(region_code) <> count(*)
        ) as has_region_conflict
    from raw_joined
    group by order_id
),
raw_expected as (
    select
        min(j._extraction_id) as extraction_id,
        max(j._extracted_at) as source_snapshot_at,
        min(j.order_date) as min_order_date,
        max(j.order_date) as max_order_date,
        cast(count(*) as bigint) as sales_line_count,
        cast(count(distinct j.order_id) as bigint) as distinct_order_count,
        cast(count(*) filter (where j.is_unknown_customer) as bigint) as unknown_customer_line_count,
        cast(count(*) filter (where j.is_unknown_product) as bigint) as unknown_product_line_count,
        cast(count(*) filter (where j.is_unknown_region) as bigint) as unknown_region_line_count,
        cast(count(*) filter (
            where j.is_unknown_customer or j.is_unknown_product or j.is_unknown_region
        ) as bigint) as any_unknown_dimension_line_count,
        cast(count(*) filter (where j.sales is null) as bigint) as missing_sales_line_count,
        cast(count(*) filter (where j.profit is null) as bigint) as missing_profit_line_count,
        cast(count(*) filter (where j.discount is null) as bigint) as missing_discount_line_count,
        case
            when count(*) filter (
                where j.is_unknown_customer or j.is_unknown_product or j.is_unknown_region
            ) = 0
                then cast(0 as decimal(38,2))
            else cast(
                sum(j.sales) filter (
                    where j.is_unknown_customer or j.is_unknown_product or j.is_unknown_region
                ) as decimal(38,2)
            )
        end as unknown_sales_amount
    from raw_joined as j
),
raw_conflict_expected as (
    select
        cast(count(*) filter (where has_header_conflict) as bigint) as order_header_conflict_order_count,
        cast(coalesce(sum(order_line_count) filter (where has_header_conflict), 0) as bigint) as order_header_conflict_line_count,
        cast(count(*) filter (where has_region_conflict) as bigint) as order_region_conflict_order_count,
        cast(coalesce(sum(order_line_count) filter (where has_region_conflict), 0) as bigint) as order_region_conflict_line_count
    from raw_order_checks
),
fct_expected as (
    select
        min(_extraction_id) as extraction_id,
        max(_extracted_at) as source_snapshot_at,
        min(order_date) as min_order_date,
        max(order_date) as max_order_date,
        cast(count(*) as bigint) as sales_line_count,
        cast(count(distinct order_id) as bigint) as distinct_order_count,
        cast(count(*) filter (where is_unknown_customer) as bigint) as unknown_customer_line_count,
        cast(count(*) filter (where is_unknown_product) as bigint) as unknown_product_line_count,
        cast(count(*) filter (where is_unknown_region) as bigint) as unknown_region_line_count,
        cast(count(*) filter (
            where is_unknown_customer or is_unknown_product or is_unknown_region
        ) as bigint) as any_unknown_dimension_line_count,
        cast(count(*) filter (where is_missing_sales) as bigint) as missing_sales_line_count,
        cast(count(*) filter (where is_missing_profit) as bigint) as missing_profit_line_count,
        cast(count(*) filter (where discount is null) as bigint) as missing_discount_line_count
    from {{ ref('fct_order_lines') }}
)

-- 1. mart_data_quality must contain exactly one snapshot row
select 'mart_data_quality_row_count' as check_name
from dq
having count(*) <> 1

union all

-- 2. mart_pipeline_metadata must contain exactly one snapshot row
select 'mart_pipeline_metadata_row_count' as check_name
from meta
having count(*) <> 1

union all

-- 3. mart_data_quality receipt lineage and bounds invariants
select 'mart_data_quality_bounds_or_lineage' as check_name
from dq
where extraction_id is distinct from '{{ var("extraction_id") }}'
   or _extracted_at is distinct from '{{ var("extracted_at") }}'::timestamptz
   or sales_line_count <= 0
   or distinct_order_count < 1
   or distinct_order_count > sales_line_count
   or unknown_customer_line_count < 0
   or unknown_customer_line_count > sales_line_count
   or unknown_product_line_count < 0
   or unknown_product_line_count > sales_line_count
   or unknown_region_line_count < 0
   or unknown_region_line_count > sales_line_count
   or any_unknown_dimension_line_count < greatest(
        unknown_customer_line_count,
        unknown_product_line_count,
        unknown_region_line_count
      )
   or any_unknown_dimension_line_count > (
        unknown_customer_line_count
        + unknown_product_line_count
        + unknown_region_line_count
      )
   or any_unknown_dimension_line_count > sales_line_count
   or missing_sales_line_count < 0
   or missing_sales_line_count > sales_line_count
   or missing_profit_line_count < 0
   or missing_profit_line_count > sales_line_count
   or missing_discount_line_count < 0
   or missing_discount_line_count > sales_line_count
   or order_header_conflict_order_count < 0
   or order_header_conflict_order_count > distinct_order_count
   or order_header_conflict_line_count < 0
   or order_header_conflict_line_count > sales_line_count
   or order_region_conflict_order_count < 0
   or order_region_conflict_order_count > distinct_order_count
   or order_region_conflict_line_count < 0
   or order_region_conflict_line_count > sales_line_count

union all

-- 4. mart_data_quality exact reconciliation vs raw sources
select 'mart_data_quality_vs_raw' as check_name
from dq
cross join raw_expected as r
cross join raw_conflict_expected as rc
where dq.extraction_id is distinct from r.extraction_id
   or dq._extracted_at is distinct from r.source_snapshot_at
   or dq.sales_line_count is distinct from r.sales_line_count
   or dq.distinct_order_count is distinct from r.distinct_order_count
   or dq.unknown_customer_line_count is distinct from r.unknown_customer_line_count
   or dq.unknown_product_line_count is distinct from r.unknown_product_line_count
   or dq.unknown_region_line_count is distinct from r.unknown_region_line_count
   or dq.any_unknown_dimension_line_count is distinct from r.any_unknown_dimension_line_count
   or dq.missing_sales_line_count is distinct from r.missing_sales_line_count
   or dq.missing_profit_line_count is distinct from r.missing_profit_line_count
   or dq.missing_discount_line_count is distinct from r.missing_discount_line_count
   or dq.unknown_sales_amount is distinct from r.unknown_sales_amount
   or dq.order_header_conflict_order_count is distinct from rc.order_header_conflict_order_count
   or dq.order_header_conflict_line_count is distinct from rc.order_header_conflict_line_count
   or dq.order_region_conflict_order_count is distinct from rc.order_region_conflict_order_count
   or dq.order_region_conflict_line_count is distinct from rc.order_region_conflict_line_count

union all

-- 5. mart_data_quality exact reconciliation vs fct_order_lines
select 'mart_data_quality_vs_fct_order_lines' as check_name
from dq
cross join fct_expected as f
where dq.extraction_id is distinct from f.extraction_id
   or dq._extracted_at is distinct from f.source_snapshot_at
   or dq.sales_line_count is distinct from f.sales_line_count
   or dq.distinct_order_count is distinct from f.distinct_order_count
   or dq.unknown_customer_line_count is distinct from f.unknown_customer_line_count
   or dq.unknown_product_line_count is distinct from f.unknown_product_line_count
   or dq.unknown_region_line_count is distinct from f.unknown_region_line_count
   or dq.any_unknown_dimension_line_count is distinct from f.any_unknown_dimension_line_count
   or dq.missing_sales_line_count is distinct from f.missing_sales_line_count
   or dq.missing_profit_line_count is distinct from f.missing_profit_line_count
   or dq.missing_discount_line_count is distinct from f.missing_discount_line_count

union all

-- 6. mart_pipeline_metadata reconciliation vs receipt, raw, and fct_order_lines
select 'mart_pipeline_metadata_reconciliation' as check_name
from meta
cross join raw_expected as r
cross join fct_expected as f
where meta.extraction_id is distinct from '{{ var("extraction_id") }}'
   or meta.source_snapshot_at is distinct from '{{ var("extracted_at") }}'::timestamptz
   or meta.extraction_id is distinct from r.extraction_id
   or meta.source_snapshot_at is distinct from r.source_snapshot_at
   or meta.min_order_date is distinct from r.min_order_date
   or meta.max_order_date is distinct from r.max_order_date
   or meta.sales_line_count is distinct from r.sales_line_count
   or meta.distinct_order_count is distinct from r.distinct_order_count
   or meta.min_order_date is distinct from f.min_order_date
   or meta.max_order_date is distinct from f.max_order_date
   or meta.sales_line_count is distinct from f.sales_line_count
   or meta.distinct_order_count is distinct from f.distinct_order_count
   or meta.min_order_date > meta.max_order_date
   or meta.built_at is null

union all

-- 7. mart_monthly_performance lineage and profit_margin guard
select 'mart_monthly_performance_guard' as check_name
from {{ ref('mart_monthly_performance') }}
where _extraction_id is distinct from '{{ var("extraction_id") }}'
   or _extracted_at is distinct from '{{ var("extracted_at") }}'::timestamptz
   or (
        (missing_sales_lines > 0 or missing_profit_lines > 0 or sales is null or sales = 0)
        and profit_margin is not null
      )
   or (
        missing_sales_lines = 0
        and missing_profit_lines = 0
        and sales is not null
        and sales <> 0
        and (
            profit_margin is null
            or abs(profit_margin - ({{ safe_ratio('profit', 'sales') }})) > 1e-12
        )
      )

union all

-- 8. mart_product_performance lineage and profit_margin guard
select 'mart_product_performance_guard' as check_name
from {{ ref('mart_product_performance') }}
where _extraction_id is distinct from '{{ var("extraction_id") }}'
   or _extracted_at is distinct from '{{ var("extracted_at") }}'::timestamptz
   or (
        (missing_sales_lines > 0 or missing_profit_lines > 0 or sales is null or sales = 0)
        and profit_margin is not null
      )
   or (
        missing_sales_lines = 0
        and missing_profit_lines = 0
        and sales is not null
        and sales <> 0
        and (
            profit_margin is null
            or abs(profit_margin - ({{ safe_ratio('profit', 'sales') }})) > 1e-12
        )
      )
