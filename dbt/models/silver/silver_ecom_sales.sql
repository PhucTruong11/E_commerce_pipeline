SELECT
    row_id, order_id, order_date, customer_id,
    {{ normalize_label('segment') }} as segment,
    region_code, product_code, quantity, sales, discount, profit,
    {{ extraction_lineage() }}
FROM {{ ref('bronze_ecom_sales')}}