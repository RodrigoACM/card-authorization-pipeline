-- One row: the report's reference date (the latest published day) and the
-- authorization summary. Every other rpt_ view is anchored on this date.
-- When a day is rejected or waits for review, the reference date stays on the
-- previous published day.
--
-- Day summary: total, its rank in the year up to that day, peak hour, decline
-- check, month to date, and year to date. Year records: the busiest day and
-- the busiest hour of the year up to the reference date.
with daily as (
    select * from {{ ref('fct_daily_authorizations') }}
),

latest as (
    select * from daily
    order by reference_date desc
    limit 1
),

busiest_day as (
    select daily.reference_date, daily.total_count
    from daily
    cross join latest
    where date_trunc('year', daily.reference_date) = date_trunc('year', latest.reference_date)
        and daily.reference_date <= latest.reference_date
    order by daily.total_count desc, daily.reference_date
    limit 1
),

busiest_hour as (
    select facts.hour_start, sum(facts.authorization_count) as total_count
    from {{ ref('fct_authorizations') }} as facts
    cross join latest
    where date_trunc('year', facts.reference_date) = date_trunc('year', latest.reference_date)
        and facts.reference_date <= latest.reference_date
    group by facts.hour_start
    order by total_count desc, facts.hour_start
    limit 1
)

select
    latest.reference_date,
    latest.batch_id,
    latest.load_id,
    latest.total_count,
    latest.year_to_date_volume_rank,
    latest.approved_count,
    latest.declined_count,
    latest.timeout_count,
    round(latest.authorized_amount_cents / 100.0, 2) as authorized_amount_brl,
    round(latest.declined_amount_cents / 100.0, 2) as declined_amount_brl,
    latest.average_ticket_brl,
    latest.peak_hour,
    lpad(latest.peak_hour::text, 2, '0') || 'h-' || lpad((latest.peak_hour + 1)::text, 2, '0') || 'h'
        as peak_hour_label,
    latest.peak_hour_count,
    latest.month_to_date_count,
    latest.year_to_date_count,
    busiest_day.reference_date as year_busiest_day,
    busiest_day.total_count as year_busiest_day_count,
    busiest_hour.hour_start as year_busiest_hour_start,
    busiest_hour.total_count as year_busiest_hour_count,
    latest.decline_rate,
    latest.decline_rate_threshold,
    latest.decline_rule_version,
    latest.is_decline_alert,
    'Daily authorizations ' || to_char(latest.reference_date, 'YYYY-MM-DD')
        || case when latest.is_decline_alert then ' · Possible authorization issue' else '' end
        as report_title,
    date_trunc('month', latest.reference_date)::date as month_start,
    date_trunc('year', latest.reference_date)::date as year_start,
    latest.published_at
from latest
cross join busiest_day
cross join busiest_hour
