-- The daily report in one wide table for Tableau: one row per calendar day
-- from January 1 of the previous year to the last day of the reference month.
-- Each chart filters it with a flag instead of reading its own view:
--
--   is_recent_day       last recent_days_window days (10): approved/declined bars
--   is_comparison_day   last comparison_days days (3): against the same weekday a week earlier
--   is_reference_month  the month day by day against last year, with the dashed projection
--   is_reference_year   the ranking of the year up to the reference date
--
-- The report_ columns repeat the one-row summary on every row, so the header
-- tiles read them with MAX() or ATTR(). The hourly side of the report (day
-- detail by brand and variant, 72-hour curve) is rpt_daily_report_hours, which
-- relates to this view on calendar_date = hour_date in one Tableau data source.
-- A day that was not published has null counts, never zeros.
with context as (
    select * from {{ ref('rpt_report_context') }}
),

month_summary as (
    select * from {{ ref('rpt_month_summary') }}
),

days as (
    select dates.*
    from {{ ref('dim_date') }} as dates
    cross join context
    where dates.calendar_date >= (date_trunc('year', context.reference_date) - interval '1 year')::date
        and dates.calendar_date < (date_trunc('month', context.reference_date) + interval '1 month')::date
),

daily as (
    select * from {{ ref('fct_daily_authorizations') }}
),

month_view as (
    select * from {{ ref('rpt_month_daily') }}
),

ranked as (
    select daily.reference_date, rank() over (order by daily.total_count desc) as volume_rank_in_year
    from daily
    cross join context
    where daily.reference_date <= context.reference_date
        and date_trunc('year', daily.reference_date) = date_trunc('year', context.reference_date)
)

select
    days.calendar_date,
    days.calendar_year,
    days.calendar_month,
    days.day_of_month,
    days.weekday_name,
    to_char(days.calendar_date, 'Dy - DD/MM') as day_label,
    to_char(days.calendar_date, 'Mon/YY') as month_label,
    days.is_holiday,
    days.holiday_name,
    days.calendar_event,
    days.seasonal_theme,

    -- Flags that select each chart's rows.
    days.calendar_date = context.reference_date as is_reference_date,
    days.calendar_date <= context.reference_date as is_elapsed,
    days.calendar_date > context.reference_date - {{ var('recent_days_window') }}
        and days.calendar_date <= context.reference_date as is_recent_day,
    days.calendar_date > context.reference_date - {{ var('comparison_days') }}
        and days.calendar_date <= context.reference_date as is_comparison_day,
    date_trunc('month', days.calendar_date) = date_trunc('month', context.reference_date) as is_reference_month,
    date_trunc('year', days.calendar_date) = date_trunc('year', context.reference_date)
        and days.calendar_date <= context.reference_date as is_reference_year,

    -- The day.
    daily.reference_date is not null as is_published,
    daily.total_count,
    daily.approved_count,
    daily.declined_count,
    daily.timeout_count,
    -- The report's bars split approved against everything else (declined + timeout).
    daily.declined_count + daily.timeout_count as not_approved_count,
    round(daily.authorized_amount_cents / 100.0, 2) as authorized_amount_brl,
    daily.average_ticket_brl,
    daily.decline_rate,
    daily.is_decline_alert,
    daily.decline_rate_threshold,
    daily.peak_hour,
    lpad(daily.peak_hour::text, 2, '0') || 'h-' || lpad(((daily.peak_hour + 1) % 24)::text, 2, '0') || 'h'
        as peak_hour_label,
    daily.peak_hour_count,
    daily.moving_average_total_count,
    daily.moving_average_days,
    (days.calendar_date - 7) as previous_week_date,
    daily.previous_week_total_count,
    daily.change_vs_previous_week,
    ranked.volume_rank_in_year,
    context.reference_date - days.calendar_date as days_before_reference,

    -- Ready-made labels (Tableau shows them as they are; numbers stay numeric above).
    to_char(round(daily.total_count / 1000.0), 'FM999,990') || 'k' as total_label,
    -- What makes the day special, for the 10-day chart: a top-5 volume of the
    -- year (ranked up to the reference date), the holiday and the retail event.
    coalesce(nullif(concat_ws(' · ',
        case when ranked.volume_rank_in_year <= 5 then '★ #' || ranked.volume_rank_in_year || ' of the year' end,
        days.holiday_name,
        case days.calendar_event
            when 'christmas_eve' then 'Christmas Eve'
            when 'mothers_day_saturday' then 'Mother''s Day Saturday'
            when 'black_friday' then 'Black Friday'
            when 'black_friday_saturday' then 'Black Friday Saturday'
            when 'black_friday_sunday' then 'Black Friday Sunday'
            when 'cyber_monday' then 'Cyber Monday'
        end), ''), ' ') as day_highlight_label,
    case when days.calendar_date > context.reference_date - {{ var('comparison_days') }}
            and days.calendar_date <= context.reference_date
        then to_char(daily.change_vs_previous_week * 100, 'FMS990.0') || '% vs last week'
        else ' '
    end as change_vs_previous_week_label,

    -- Same calendar day last year (the month view is aligned by calendar day).
    (days.calendar_date - interval '1 year')::date as previous_year_date,
    previous_year.total_count as previous_year_total_count,

    -- Projection for the rest of the reference month; the reference day repeats
    -- its actual so the dashed line starts there.
    month_view.projected_total_count,
    month_view.baseline_method,
    month_view.baseline_date,

    -- One-row summary, repeated on every row for the header tiles.
    context.reference_date as report_reference_date,
    context.report_title,
    (
        select reference_day.seasonal_theme
        from {{ ref('dim_date') }} as reference_day
        where reference_day.calendar_date = context.reference_date
    ) as report_theme,
    context.total_count as report_total_count,
    context.year_to_date_volume_rank as report_year_rank,
    context.peak_hour_label as report_peak_hour_label,
    context.peak_hour_count as report_peak_hour_count,
    context.average_ticket_brl as report_average_ticket_brl,
    context.authorized_amount_brl as report_authorized_amount_brl,
    context.decline_rate as report_decline_rate,
    context.decline_rate_threshold as report_decline_rate_threshold,
    context.decline_rule_version as report_decline_rule_version,
    context.is_decline_alert as report_is_decline_alert,
    context.year_to_date_count as report_year_to_date_count,
    context.year_busiest_day as report_year_busiest_day,
    context.year_busiest_day_count as report_year_busiest_day_count,
    context.year_busiest_hour_start as report_year_busiest_hour_start,
    context.year_busiest_hour_count as report_year_busiest_hour_count,
    month_summary.month_label as report_month_label,
    month_summary.month_to_date_count as report_month_to_date_count,
    month_summary.previous_year_month_to_date_count as report_previous_year_month_to_date_count,
    month_summary.month_to_date_change as report_month_to_date_change,
    month_summary.previous_year_month_count as report_previous_year_month_count,
    month_summary.projected_month_count as report_projected_month_count,

    -- The summary as ready-made labels.
    to_char(context.reference_date, 'Mon FMDD, YYYY') as report_reference_date_label,
    to_char(context.total_count, 'FM999,999,990') as report_total_label,
    '#' || context.year_to_date_volume_rank || ' volume of the year' as report_year_rank_label,
    '(' || context.peak_hour_label || ') - ' || to_char(context.peak_hour_count, 'FM999,999,990')
        as report_peak_hour_text,
    to_char(context.month_to_date_count, 'FM999,999,999,990') as report_month_to_date_label,
    to_char(context.year_to_date_count, 'FM999,999,999,990') as report_year_to_date_label,
    to_char(context.year_busiest_day_count, 'FM999,999,990') as report_year_busiest_day_label,
    '(' || to_char(context.year_busiest_day, 'DD/Mon') || ')' as report_year_busiest_day_date_label,
    '(' || to_char(context.year_busiest_hour_start, 'HH24') || 'h-'
        || to_char(context.year_busiest_hour_start + interval '1 hour', 'HH24') || 'h) - '
        || to_char(context.year_busiest_hour_count, 'FM999,999,990') as report_year_busiest_hour_label,
    '(' || to_char(context.year_busiest_hour_start, 'DD/Mon') || ')' as report_year_busiest_hour_date_label,
    'R$ ' || to_char(context.authorized_amount_brl / 1000000.0, 'FM999,990.0') || 'M' as report_authorized_amount_label,
    'R$ ' || to_char(context.average_ticket_brl, 'FM999,990.00') as report_average_ticket_label,
    to_char(context.decline_rate * 100, 'FM990.0') || '%' as report_decline_rate_label,
    'limit ' || to_char(context.decline_rate_threshold * 100, 'FM990') || '%' as report_decline_limit_label,
    to_char(month_summary.month_to_date_count / 1000000.0, 'FM999,990.00') || 'M ('
        || to_char(month_summary.month_to_date_change * 100, 'FMS990.0') || '%)' as report_month_to_date_short_label,
    to_char(month_summary.previous_year_month_to_date_count / 1000000.0, 'FM999,990.00') || 'M'
        as report_previous_year_month_to_date_short_label,
    to_char(month_summary.projected_month_count / 1000000.0, 'FM999,990.00') || 'M  vs  '
        || to_char(month_summary.previous_year_month_count / 1000000.0, 'FM999,990.00') || 'M last year'
        as report_projection_label,
    -- The month block, split so Tableau can stack the values and color the
    -- change: the *_up_label is set only when the change is >= 0 (green), the
    -- *_down_label only when it is negative (red).
    to_char(month_summary.month_to_date_count / 1000000.0, 'FM999,990.00') || 'M'
        as report_month_to_date_value_label,
    case when month_summary.month_to_date_change >= 0
        then to_char(month_summary.month_to_date_change * 100, 'FMS990.0') || '%' end
        as report_month_change_up_label,
    case when month_summary.month_to_date_change < 0
        then to_char(month_summary.month_to_date_change * 100, 'FMS990.0') || '%' end
        as report_month_change_down_label,
    to_char(month_summary.projected_month_count / 1000000.0, 'FM999,990.00') || 'M'
        as report_projected_month_value_label,
    to_char(month_summary.previous_year_month_count / 1000000.0, 'FM999,990.00') || 'M'
        as report_previous_year_month_value_label,
    case when month_summary.projected_month_count >= month_summary.previous_year_month_count
        then to_char((month_summary.projected_month_count::numeric
            / nullif(month_summary.previous_year_month_count, 0) - 1) * 100, 'FMS990.0') || '%' end
        as report_projection_change_up_label,
    case when month_summary.projected_month_count < month_summary.previous_year_month_count
        then to_char((month_summary.projected_month_count::numeric
            / nullif(month_summary.previous_year_month_count, 0) - 1) * 100, 'FMS990.0') || '%' end
        as report_projection_change_down_label,
    -- Summary tiles and the top-5 note (null when the day is not in the year's top 5).
    to_char(context.reference_date, 'Dy - DD/MM') as report_reference_day_label,
    case when context.year_to_date_volume_rank <= 5
        then '★ #' || context.year_to_date_volume_rank || ' volume of the year' end as report_top_volume_note,
    context.peak_hour_label as report_peak_hour_range_label,
    to_char(context.peak_hour_count, 'FM999,999,990') as report_peak_hour_count_label,
    to_char(context.year_busiest_hour_start, 'HH24') || 'h-'
        || to_char(context.year_busiest_hour_start + interval '1 hour', 'HH24') || 'h'
        as report_year_busiest_hour_range_label,
    to_char(context.year_busiest_hour_count, 'FM999,999,990') as report_year_busiest_hour_count_label,
    to_char(context.reference_date, 'Mon/YY') as report_month_short_label,
    to_char(context.reference_date - interval '1 year', 'Mon/YY') as report_previous_year_month_short_label,
    extract(day from context.reference_date)::int as report_cut_off_day
from days
cross join context
cross join month_summary
left join daily
    on daily.reference_date = days.calendar_date
left join daily as previous_year
    on previous_year.reference_date = (days.calendar_date - interval '1 year')::date
left join month_view
    on month_view.calendar_date = days.calendar_date
left join ranked
    on ranked.reference_date = days.calendar_date
