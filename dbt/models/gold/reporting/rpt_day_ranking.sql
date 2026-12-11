-- Days of the reference year, up to the reference date, ranked by total
-- volume (1 = busiest). Ties share a rank.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
)

select
    daily.reference_date,
    dates.weekday_name,
    dates.is_holiday,
    dates.holiday_name,
    dates.calendar_event,
    daily.total_count,
    daily.approved_count,
    round(daily.authorized_amount_cents / 100.0, 2) as authorized_amount_brl,
    daily.average_ticket_brl,
    rank() over (order by daily.total_count desc) as volume_rank,
    rank() over (order by daily.authorized_amount_cents desc) as authorized_amount_rank,
    daily.reference_date = context.reference_date as is_reference_date
from {{ ref('fct_daily_authorizations') }} as daily
cross join context
inner join {{ ref('dim_date') }} as dates
    on dates.calendar_date = daily.reference_date
where daily.reference_date <= context.reference_date
    and extract(year from daily.reference_date) = extract(year from context.reference_date)
