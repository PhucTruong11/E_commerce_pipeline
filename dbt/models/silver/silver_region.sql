select
    region_code,
    {{ normalize_label('city') }} as city,
    {{ normalize_label('state') }} as state,
    {{ normalize_label('country') }} as country,
    country_latitude,
    country_longitude,
    {{ normalize_label('region') }} as region,
    {{ normalize_label('market') }} as market,
    {{ extraction_lineage() }}
from {{ ref('bronze_region') }}
