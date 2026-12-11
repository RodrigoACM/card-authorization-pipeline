-- Daily totals and rates of the valid batches. decline_rate excludes
-- timeouts: declined / (approved + declined).
with authorizations as (
    select * from {{ ref('authorizations') }}
),

daily as (
    select
        reference_date,
        batch_id,
        sum(authorization_count) as total_count,
        sum(authorization_count) filter (where status = 'approved') as approved_count,
        sum(authorization_count) filter (where status = 'declined') as declined_count,
        sum(authorization_count) filter (where status = 'timeout') as timeout_count,
        sum(requested_amount_cents) as requested_amount_cents,
        sum(authorized_amount_cents) as authorized_amount_cents,
        sum(declined_amount_cents) as declined_amount_cents,
        max(max_requested_amount_cents) as max_requested_amount_cents,
        count(distinct hour) as hours_present
    from authorizations
    group by reference_date, batch_id
)

select
    daily.reference_date,
    daily.batch_id,
    daily.total_count,
    coalesce(daily.approved_count, 0) as approved_count,
    coalesce(daily.declined_count, 0) as declined_count,
    coalesce(daily.timeout_count, 0) as timeout_count,
    daily.requested_amount_cents,
    daily.authorized_amount_cents,
    daily.declined_amount_cents,
    daily.max_requested_amount_cents,
    round(coalesce(daily.approved_count, 0)::numeric / daily.total_count, 6) as approval_rate,
    round(
        coalesce(daily.declined_count, 0)::numeric
        / nullif(coalesce(daily.approved_count, 0) + coalesce(daily.declined_count, 0), 0),
        6
    ) as decline_rate,
    round(coalesce(daily.timeout_count, 0)::numeric / daily.total_count, 6) as timeout_rate,
    round(daily.authorized_amount_cents::numeric / nullif(daily.approved_count, 0) / 100, 2)
        as average_ticket_brl,
    daily.hours_present,
    calendar.iso_weekday,
    calendar.weekday_name,
    calendar.is_holiday,
    calendar.holiday_name,
    calendar.is_business_day,
    calendar.comparison_group,
    calendar.calendar_event
from daily
left join {{ ref('calendar_days') }} as calendar
    on calendar.calendar_date = daily.reference_date
