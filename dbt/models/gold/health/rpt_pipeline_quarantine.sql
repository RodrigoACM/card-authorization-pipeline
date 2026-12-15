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
    -- Bar label on the dashboard: the reason and the day of the batch.
    reasons.reason || ' · ' || to_char(reasons.reference_date, 'DD/MM/YY') as quarantine_label
from reasons
inner join {{ ref('batch_quality') }} as quality
    on quality.batch_id = reasons.batch_id
group by reasons.batch_id, reasons.reference_date, reasons.load_id, reasons.reason,
    quality.quarantined_row_count
