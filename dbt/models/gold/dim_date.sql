-- Calendar dimension: one row per day of the configured calendar, with the
-- holiday profile, comparison group, and the same date one year earlier for
-- month-to-date comparisons.
select
    calendar_date,
    calendar_year,
    calendar_month,
    trim(to_char(calendar_date, 'Month')) as month_name,
    to_char(calendar_date, 'YYYY-MM') as year_month,
    extract(day from calendar_date)::smallint as day_of_month,
    iso_weekday,
    weekday_name,
    iso_weekday in (6, 7) as is_weekend,
    is_holiday,
    holiday_name,
    is_business_day,
    comparison_group,
    calendar_event,
    seasonal_theme,
    (calendar_date - interval '1 year')::date as same_date_previous_year
from {{ ref('calendar_days') }}
