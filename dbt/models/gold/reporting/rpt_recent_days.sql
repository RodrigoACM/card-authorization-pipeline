-- Approved and declined authorizations of the recent days that end on the
-- reference date (recent_days_window, 10 by default), with the trailing
-- moving average and the same weekday one week earlier. The last
-- comparison_days days (3 by default) are flagged, to compare them with the
-- same weekdays of the previous week. Every day appears: a day that was not
-- published has is_published = false and null counts, never zeros.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

days as (
    select (context.reference_date - offset_days)::date as calendar_date, offset_days
    from context
    cross join generate_series(0, {{ var('recent_days_window') }} - 1) as offset_days
)

select
    days.calendar_date,
    to_char(days.calendar_date, 'Dy DD/MM') as day_label,
    dates.weekday_name,
    dates.is_holiday,
    dates.holiday_name,
    daily.reference_date is not null as is_published,
    days.offset_days < {{ var('comparison_days') }} as is_comparison_day,
    daily.total_count,
    daily.approved_count,
    daily.declined_count,
    daily.timeout_count,
    round(daily.authorized_amount_cents / 100.0, 2) as authorized_amount_brl,
    round(daily.declined_amount_cents / 100.0, 2) as declined_amount_brl,
    daily.moving_average_total_count,
    daily.moving_average_approved_count,
    daily.moving_average_declined_count,
    daily.moving_average_days,
    (days.calendar_date - 7) as previous_week_date,
    daily.previous_week_total_count,
    daily.change_vs_previous_week,
    daily.decline_rate,
    daily.decline_rate_threshold,
    daily.decline_rule_version,
    daily.is_decline_alert
from days
left join {{ ref('dim_date') }} as dates
    on dates.calendar_date = days.calendar_date
left join {{ ref('fct_daily_authorizations') }} as daily
    on daily.reference_date = days.calendar_date
