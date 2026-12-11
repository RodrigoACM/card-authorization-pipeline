-- Standardized authorization groups of every valid batch, at the
-- date x hour x brand x card variant x response code grain.
with records as (
    select * from {{ ref('int_authorization_records_checked') }}
),

valid_batches as (
    select batch_id
    from {{ ref('int_batch_checks') }}
    where cardinality(rejection_reasons) = 0
),

calendar as (
    select * from {{ ref('calendar_days') }}
)

select
    records.batch_id,
    records.record_number,
    records.load_id,
    records.reference_date,
    records.hour,
    (records.reference_date + make_interval(hours => records.hour))::timestamp as hour_start,
    records.brand,
    records.card_variant,
    records.card_variant_label,
    records.variant_rank,
    records.response_code,
    records.response_description,
    records.status,
    records.authorization_count,
    records.requested_amount_cents,
    case when records.status = 'approved' then records.requested_amount_cents else 0 end
        as authorized_amount_cents,
    case when records.status = 'declined' then records.requested_amount_cents else 0 end
        as declined_amount_cents,
    case when records.status = 'timeout' then records.requested_amount_cents else 0 end
        as timeout_amount_cents,
    records.max_requested_amount_cents,
    round(records.requested_amount_cents::numeric / records.authorization_count / 100, 2)
        as average_requested_amount_brl,
    calendar.iso_weekday,
    calendar.weekday_name,
    calendar.is_holiday,
    calendar.holiday_name,
    calendar.is_business_day,
    calendar.comparison_group,
    calendar.calendar_event,
    records.loaded_at
from records
inner join valid_batches
    on valid_batches.batch_id = records.batch_id
left join calendar
    on calendar.calendar_date = records.reference_date
