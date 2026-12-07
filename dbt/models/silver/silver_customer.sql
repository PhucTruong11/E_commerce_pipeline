select
    customer_id,
    first_name,
    last_name,
    birth_date,
    {{ normalize_label('marital_status') }} as marital_status,
    {{ normalize_label('gender') }} as gender,
    email_address,
    annual_income,
    {{ normalize_label('education_level') }} as education_level,
    {{ normalize_label('occupation') }} as occupation,
    {{ normalize_label('home_owner') }} as home_owner,
    {{ extraction_lineage() }}
from {{ ref('bronze_customer') }}
