-- One row: the report's reference date, the latest published day, with its
-- decline-rate check and the title Tableau shows. Every other rpt_ view is
-- anchored on this date. When a day is rejected or waits for review, the
-- reference date stays on the previous published day.
with daily as (
    select * from {{ ref('fct_daily_authorizations') }}
),

latest as (
    select * from daily
    order by reference_date desc
    limit 1
)

select
    latest.reference_date,
    latest.batch_id,
    latest.load_id,
    latest.total_count,
    latest.approved_count,
    latest.declined_count,
    latest.timeout_count,
    round(latest.authorized_amount_cents / 100.0, 2) as authorized_amount_brl,
    round(latest.declined_amount_cents / 100.0, 2) as declined_amount_brl,
    latest.average_ticket_brl,
    latest.decline_rate,
    latest.decline_rate_threshold,
    latest.decline_rule_version,
    latest.is_decline_alert,
    'Daily authorizations ' || to_char(latest.reference_date, 'YYYY-MM-DD')
        || case when latest.is_decline_alert then ' · Possible authorization issue' else '' end
        as report_title,
    (latest.reference_date - 7) as eight_day_start,
    date_trunc('month', latest.reference_date)::date as month_to_date_start,
    (date_trunc('year', latest.reference_date))::date as year_start,
    latest.published_at
from latest
