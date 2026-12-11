-- Every Bronze record of an invalid batch, kept for investigation. A record
-- with no problem of its own carries batch_rejected, since the whole batch is
-- held back. Silver plus quarantine always equals Bronze.
with records as (
    select * from {{ ref('int_authorization_records_checked') }}
),

invalid_batches as (
    select batch_id, rejection_reasons
    from {{ ref('int_batch_checks') }}
    where cardinality(rejection_reasons) > 0
)

select
    records.batch_id,
    records.record_number,
    records.load_id,
    records.format_version,
    records.reference_date,
    records.hour,
    records.brand,
    records.card_variant,
    records.response_code,
    records.status,
    records.authorization_count,
    records.requested_amount_cents,
    records.max_requested_amount_cents,
    case when cardinality(records.record_issues) > 0
        then records.record_issues
        else array['batch_rejected']
    end as quarantine_reasons,
    invalid_batches.rejection_reasons as batch_rejection_reasons,
    current_timestamp as quarantined_at
from records
inner join invalid_batches
    on invalid_batches.batch_id = records.batch_id
