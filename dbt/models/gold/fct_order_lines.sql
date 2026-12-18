-- Grain: row_id (one sales line). Preserves unknown dimension lookups, missing money, and extraction lineage.
-- Internal only: customer_id is linkable. Excludes names, emails, birth dates and income.
select
    row_id,
    order_id,
    order_date,
    customer_id,
    product_code,
    region_code,
    segment,
    country,
    market,
    product_name,
    category,
    subcategory,
    quantity,
    sales,
    discount,
    profit,
    is_unknown_customer,
    is_unknown_product,
    is_unknown_region,
    is_missing_sales,
    is_missing_profit,
    {{ extraction_lineage() }}
from {{ ref('int_order_lines_enriched') }}
