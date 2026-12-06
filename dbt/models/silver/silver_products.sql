SELECT
    product_code,
    {{ normalize_label('product') }} AS product_name,
    {{ normalize_label('catgory') }} AS category,
    {{ normalize_label('subcategory') }} AS subcategory,
    {{ extraction_lineage() }}
FROM {{ ref('bronze_product') }}