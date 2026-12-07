-- Reconciles row counts, null counts, and exact sums of quantity/sales/profit
-- from raw.ecom_sales through Bronze, Silver, enriched intermediate, Gold fact, and Gold marts.
with baseline as (
    select
        cast(count(*) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(count(*) filter (where quantity is null) as bigint) as null_quantity_count,
        cast(count(*) filter (where sales is null) as bigint) as null_sales_count,
        cast(count(*) filter (where profit is null) as bigint) as null_profit_count
    from {{ source('raw', 'ecom_sales') }}
),
stages as (
    select
        'bronze_ecom_sales' as stage,
        cast(count(*) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(count(*) filter (where quantity is null) as bigint) as null_quantity_count,
        cast(count(*) filter (where sales is null) as bigint) as null_sales_count,
        cast(count(*) filter (where profit is null) as bigint) as null_profit_count
    from {{ ref('bronze_ecom_sales') }}

    union all

    select
        'silver_ecom_sales' as stage,
        cast(count(*) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(count(*) filter (where quantity is null) as bigint) as null_quantity_count,
        cast(count(*) filter (where sales is null) as bigint) as null_sales_count,
        cast(count(*) filter (where profit is null) as bigint) as null_profit_count
    from {{ ref('silver_ecom_sales') }}

    union all

    select
        'int_order_lines_enriched' as stage,
        cast(count(*) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(count(*) filter (where quantity is null) as bigint) as null_quantity_count,
        cast(count(*) filter (where sales is null) as bigint) as null_sales_count,
        cast(count(*) filter (where profit is null) as bigint) as null_profit_count
    from {{ ref('int_order_lines_enriched') }}

    union all

    select
        'fct_order_lines' as stage,
        cast(count(*) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(count(*) filter (where quantity is null) as bigint) as null_quantity_count,
        cast(count(*) filter (where sales is null) as bigint) as null_sales_count,
        cast(count(*) filter (where profit is null) as bigint) as null_profit_count
    from {{ ref('fct_order_lines') }}

    union all

    select
        'mart_monthly_performance' as stage,
        cast(coalesce(sum(line_count), 0) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(0 as bigint) as null_quantity_count,
        cast(coalesce(sum(missing_sales_lines), 0) as bigint) as null_sales_count,
        cast(coalesce(sum(missing_profit_lines), 0) as bigint) as null_profit_count
    from {{ ref('mart_monthly_performance') }}

    union all

    select
        'mart_product_performance' as stage,
        cast(coalesce(sum(line_count), 0) as bigint) as row_count,
        cast(sum(quantity) as bigint) as quantity_sum,
        cast(sum(sales) as decimal(38,2)) as sales_sum,
        cast(sum(profit) as decimal(38,2)) as profit_sum,
        cast(0 as bigint) as null_quantity_count,
        cast(coalesce(sum(missing_sales_lines), 0) as bigint) as null_sales_count,
        cast(coalesce(sum(missing_profit_lines), 0) as bigint) as null_profit_count
    from {{ ref('mart_product_performance') }}
)
select s.stage
from stages as s
cross join baseline as b
where s.row_count is distinct from b.row_count
   or s.quantity_sum is distinct from b.quantity_sum
   or s.sales_sum is distinct from b.sales_sum
   or s.profit_sum is distinct from b.profit_sum
   or s.null_quantity_count is distinct from b.null_quantity_count
   or s.null_sales_count is distinct from b.null_sales_count
   or s.null_profit_count is distinct from b.null_profit_count
