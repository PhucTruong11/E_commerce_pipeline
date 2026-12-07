select
    s.row_id,
    s.order_id,
    s.order_date,
    s.customer_id,
    s.segment,
    s.region_code,
    s.product_code,
    s.quantity,
    s.sales,
    s.discount,
    s.profit,
    p.product_name,
    p.category,
    p.subcategory,
    r.country,
    r.market,
    c.customer_id is null as is_unknown_customer,
    p.product_code is null as is_unknown_product,
    r.region_code is null as is_unknown_region,
    s.sales is null as is_missing_sales,
    s.profit is null as is_missing_profit,
    s._extraction_id,
    s._extracted_at,
    s._source_table
from {{ ref('silver_ecom_sales') }} as s
left join {{ ref('silver_products') }} as p
    on s.product_code = p.product_code
left join {{ ref('silver_region') }} as r
    on s.region_code = r.region_code
left join {{ ref('silver_customer') }} as c
    on s.customer_id = c.customer_id
