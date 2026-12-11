-- One row per batch in Bronze: reconciliation with the manifest, record-level
-- problems, hour coverage, and the quality status that gates publication.
-- A missing hour is reported but does not make the batch invalid.
with checks as (
    select * from {{ ref('int_batch_checks') }}
)

select
    batch_id,
    reference_date,
    load_id,
    content_sha256,
    declared_row_count,
    declared_authorization_count,
    bronze_row_count,
    bronze_authorization_count,
    bronze_requested_amount_cents,
    case when cardinality(rejection_reasons) = 0 then bronze_row_count else 0 end as silver_row_count,
    case when cardinality(rejection_reasons) = 0 then 0 else bronze_row_count end as quarantined_row_count,
    invalid_record_count,
    hours_present,
    missing_hours,
    rejection_reasons,
    case when cardinality(rejection_reasons) = 0 then 'valid' else 'invalid' end as quality_status,
    current_timestamp as checked_at
from checks
