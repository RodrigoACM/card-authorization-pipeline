-- One row for the month header: month to date against the same days of the
-- previous year, last year's full month, and the projected month total.
with month_daily as (
    select * from {{ ref('rpt_month_daily') }}
)

select
    to_char(min(calendar_date), 'FMMonth YYYY') as month_label,
    max(calendar_date) filter (where is_reference_date) as reference_date,
    max(day_of_month) filter (where is_reference_date) as cut_off_day,
    sum(total_count) as month_to_date_count,
    -- Like for like: last year's volume only on the days published this year,
    -- so a rejected or pending day does not read as a drop.
    sum(previous_year_total_count) filter (where is_elapsed and is_published) as previous_year_month_to_date_count,
    round(
        (sum(total_count) filter (where previous_year_total_count is not null))::numeric
        / nullif(sum(previous_year_total_count) filter (where is_elapsed and is_published), 0) - 1,
        6
    ) as month_to_date_change,
    sum(previous_year_total_count) as previous_year_month_count,
    max(growth_factor) as growth_factor,
    case when coalesce(bool_and(projected_total_count is not null) filter (where is_projection), true)
        then sum(total_count) + coalesce(sum(projected_total_count) filter (where is_projection), 0)
    end as projected_month_count,
    count(*) filter (where is_elapsed and not is_published) as unpublished_elapsed_days
from month_daily
