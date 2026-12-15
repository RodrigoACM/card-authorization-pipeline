-- Every published day, with amounts in BRL, the calendar profile, and the
-- decline-rate rule applied. Source for history, rankings by month, and the
-- pipeline health view.
select
    daily.reference_date,
    dates.calendar_year,
    dates.calendar_month,
    dates.month_name,
    dates.year_month,
    dates.day_of_month,
    dates.weekday_name,
    dates.is_holiday,
    dates.holiday_name,
    dates.comparison_group,
    dates.calendar_event,
    daily.total_count,
    daily.approved_count,
    daily.declined_count,
    daily.timeout_count,
    round(daily.requested_amount_cents / 100.0, 2) as requested_amount_brl,
    round(daily.authorized_amount_cents / 100.0, 2) as authorized_amount_brl,
    round(daily.declined_amount_cents / 100.0, 2) as declined_amount_brl,
    round(daily.max_requested_amount_cents / 100.0, 2) as max_requested_amount_brl,
    daily.approval_rate,
    daily.decline_rate,
    daily.timeout_rate,
    daily.average_ticket_brl,
    daily.hours_present,
    daily.missing_hours,
    -- Tableau does not read PostgreSQL arrays.
    array_to_string(daily.missing_hours, ', ') as missing_hours_label,
    daily.decline_rate_threshold,
    daily.decline_rule_version,
    daily.is_decline_alert,
    daily.batch_id,
    daily.load_id,
    daily.published_at
from {{ ref('fct_daily_authorizations') }} as daily
inner join {{ ref('dim_date') }} as dates
    on dates.calendar_date = daily.reference_date
