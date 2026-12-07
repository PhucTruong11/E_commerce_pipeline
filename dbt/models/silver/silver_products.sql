select
    product_code,
    {{ normalize_label('product') }} as product_name,
    {{ normalize_label('category') }} as category,
    {{ normalize_label('subcategory') }} as subcategory,
    {{ extraction_lineage() }}
from {{ ref('bronze_product') }}
