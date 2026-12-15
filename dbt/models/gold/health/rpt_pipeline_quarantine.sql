-- Records held in quarantine, by batch and reason, for Tableau. Only batches
-- that are invalid in the current Silver build appear. A record can carry
-- several reasons, so the counts of one batch overlap across reasons; use
-- batch_quarantined_row_count for the batch total.
with reasons as (
    select
        quarantine.batch_id,
        quarantine.reference_date,
        quarantine.load_id,
        reason,
        quarantine.authorization_count,
        quarantine.requested_amount_cents,
        quarantine.batch_rejection_reasons,
        quarantine.quarantined_at
    from {{ ref('authorization_quarantine') }} as quarantine
    cross join lateral unnest(quarantine.quarantine_reasons) as reason
)

select
    reasons.batch_id,
    reasons.reference_date,
    reasons.load_id,
    reasons.reason as quarantine_reason,
    count(*) as row_count,
    sum(reasons.authorization_count) as authorization_count,
    round(sum(reasons.requested_amount_cents) / 100.0, 2) as requested_amount_brl,
    quality.quarantined_row_count as batch_quarantined_row_count,
    array_to_string(min(reasons.batch_rejection_reasons), ', ') as batch_rejection_reasons,
    max(reasons.quarantined_at) as quarantined_at,
    -- Dashboard labels: the batch, then each reason in plain English. A batch
    -- with any invalid record is rejected whole, so its valid records are
    -- quarantined too, as batch_rejected.
    'Batch ' || to_char(reasons.reference_date, 'DD/MM/YY') || ' · '
        || to_char(quality.quarantined_row_count, 'FM999,999,990') || ' records' as quarantine_batch_label,
    case reasons.reason
        when 'batch_rejected' then 'Valid, but the batch was rejected'
        when 'approved_zero_amount' then 'Approved with a zero amount'
        when 'duplicate_grain' then 'Duplicate key'
        when 'unknown_response_code' then 'Unknown response code'
        when 'status_mismatch' then 'Status does not match the code'
        when 'unknown_brand' then 'Unknown brand'
        when 'unknown_card_variant' then 'Unknown card variant'
        when 'invalid_hour' then 'Invalid hour'
        when 'non_positive_count' then 'Count zero or negative'
        when 'invalid_amount' then 'Invalid amount'
        when 'inconsistent_max_amount' then 'Largest amount inconsistent'
        when 'unsupported_format_version' then 'Unsupported file format'
        when 'reference_date_mismatch' then 'Batch ID does not match the date'
        else reasons.reason
    end as quarantine_reason_label,
    ((select max(calendar_date) from {{ ref('rpt_pipeline_days') }})
        - reasons.reference_date) as quarantine_days_before_last
from reasons
inner join {{ ref('batch_quality') }} as quality
    on quality.batch_id = reasons.batch_id
group by reasons.batch_id, reasons.reference_date, reasons.load_id, reasons.reason,
    quality.quarantined_row_count
