{% test snapshot_matches_receipt(model, source_table) %}
select count(*) as row_count,
    count(*) filter (where
        _extraction_id is distinct from '{{ var("extraction_id") }}'
        or _extracted_at is distinct from '{{ var("extracted_at") }}'::timestamptz
        or _source_table is distinct from '{{ source_table }}'
    ) as mismatched_lineage
from {{ model }}
having count(*) = 0 or mismatched_lineage > 0
{% endtest %}
