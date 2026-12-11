-- The reference month day by day against the same month of the previous year,
-- aligned by calendar day (1 to 31) on purpose, so weekend and holiday shifts
-- between the years stay visible. Days after the reference date carry a
-- projection for the dashed line.
--
-- Projection: projected = baseline x growth_factor.
-- - baseline: last year's volume on the comparable day, in this order:
--   1. a calendar event (Black Friday, its Saturday and Sunday, Cyber Monday,
--      Christmas Eve, the Saturday before Mother's Day) uses the same event
--      last year;
--   2. otherwise the day 364 days earlier (same weekday), when it is in the
--      same comparison group and is not an event day itself;
--   3. otherwise the median of last year's same-month non-event days in this
--      day's comparison group, so a holiday is projected like last year's
--      Sundays and holidays.
--   Weekday alignment is what makes the month's mix of weekdays count: a
--   month with five Saturdays projects five Saturday volumes.
-- - growth_factor: actual volume / baseline over the elapsed published days
--   of the month (marginal growth against last year).
-- Campaigns and other one-off events are not projected.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

daily as (
    select reference_date, total_count from {{ ref('fct_daily_authorizations') }}
),

calendar as (
    select calendar_date, weekday_name, is_holiday, holiday_name, comparison_group, calendar_event
    from {{ ref('calendar_days') }}
),

month_days as (
    select
        generated::date as calendar_date,
        generated::date <= context.reference_date as is_elapsed,
        generated::date = context.reference_date as is_reference_date
    from context
    cross join generate_series(
        date_trunc('month', context.reference_date),
        date_trunc('month', context.reference_date) + interval '1 month' - interval '1 day',
        interval '1 day'
    ) as generated
),

previous_year_group_medians as (
    select
        calendar.comparison_group,
        percentile_cont(0.5) within group (order by daily.total_count) as median_total_count
    from daily
    inner join calendar
        on calendar.calendar_date = daily.reference_date
    cross join context
    where date_trunc('month', daily.reference_date)
        = date_trunc('month', context.reference_date) - interval '1 year'
        and calendar.calendar_event is null
    group by calendar.comparison_group
),

previous_year_events as (
    select calendar.calendar_event, calendar.calendar_date, daily.total_count
    from daily
    inner join calendar
        on calendar.calendar_date = daily.reference_date
    cross join context
    where calendar.calendar_event is not null
        and extract(year from daily.reference_date) = extract(year from context.reference_date) - 1
),

matched as (
    select
        month_days.*,
        current_day.weekday_name,
        current_day.is_holiday,
        current_day.holiday_name,
        current_day.comparison_group,
        current_day.calendar_event,
        case
            when current_day.calendar_event is not null
                then event_match.calendar_date
            when same_weekday.comparison_group = current_day.comparison_group
                and same_weekday.calendar_event is null
                then same_weekday.calendar_date
        end as matched_date,
        case
            when current_day.calendar_event is not null then 'same_event_last_year'
            else 'same_weekday_last_year'
        end as matched_method
    from month_days
    left join calendar as current_day
        on current_day.calendar_date = month_days.calendar_date
    left join calendar as same_weekday
        on same_weekday.calendar_date = month_days.calendar_date - 364
    left join previous_year_events as event_match
        on event_match.calendar_event = current_day.calendar_event
),

days as (
    select
        matched.*,
        actual.total_count,
        previous_year.calendar_date as previous_year_date,
        previous_year.weekday_name as previous_year_weekday_name,
        previous_year.is_holiday as previous_year_is_holiday,
        previous_year.calendar_event as previous_year_calendar_event,
        previous_year_actual.total_count as previous_year_total_count,
        case
            when matched_actual.total_count is not null then matched.matched_method
            when medians.median_total_count is not null then 'group_median_last_year'
        end as baseline_method,
        case when matched_actual.total_count is not null then matched.matched_date end
            as baseline_date,
        coalesce(
            matched_actual.total_count::numeric, round(medians.median_total_count::numeric, 1)
        ) as baseline_total_count
    from matched
    left join daily as actual
        on actual.reference_date = matched.calendar_date
        and matched.is_elapsed
    left join calendar as previous_year
        on previous_year.calendar_date = (matched.calendar_date - interval '1 year')::date
    left join daily as previous_year_actual
        on previous_year_actual.reference_date = (matched.calendar_date - interval '1 year')::date
    left join daily as matched_actual
        on matched_actual.reference_date = matched.matched_date
    left join previous_year_group_medians as medians
        on medians.comparison_group = matched.comparison_group
),

growth as (
    select round(sum(total_count) / nullif(sum(baseline_total_count), 0), 6) as growth_factor
    from days
    where is_elapsed and total_count is not null and baseline_total_count is not null
)

select
    days.calendar_date,
    extract(day from days.calendar_date)::smallint as day_of_month,
    days.weekday_name,
    days.is_holiday,
    days.holiday_name,
    days.comparison_group,
    days.calendar_event,
    days.is_elapsed,
    days.is_reference_date,
    days.total_count is not null as is_published,
    days.total_count,
    days.previous_year_date,
    days.previous_year_weekday_name,
    days.previous_year_is_holiday,
    days.previous_year_calendar_event,
    days.previous_year_total_count,
    days.baseline_method,
    days.baseline_date,
    days.baseline_total_count,
    growth.growth_factor,
    not days.is_elapsed as is_projection,
    case
        when not days.is_elapsed then round(days.baseline_total_count * growth.growth_factor)::bigint
        -- The reference day repeats its actual, so the dashed line starts there.
        when days.is_reference_date then days.total_count
    end as projected_total_count
from days
cross join growth
