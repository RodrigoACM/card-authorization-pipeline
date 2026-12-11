-- One row per published day: totals, rates, weighted average ticket, peak
-- hour, month-to-date and year-to-date totals, the day's rank in its year up
-- to that day, a trailing moving average, the same weekday one week earlier,
-- and the decline-rate rule in effect on the reference date. The rule comes from the
-- versioned alert_rules seed, so reprocessing an old day applies the rule of
-- its own date. A decline spike is valid data: it is published with an alert,
-- never held back.
with facts as (
    select
        reference_date,
        batch_id,
        load_id,
        sum(authorization_count) as total_count,
        sum(approved_count) as approved_count,
        sum(declined_count) as declined_count,
        sum(timeout_count) as timeout_count,
        sum(requested_amount_cents) as requested_amount_cents,
        sum(authorized_amount_cents) as authorized_amount_cents,
        sum(declined_amount_cents) as declined_amount_cents,
        sum(timeout_amount_cents) as timeout_amount_cents,
        max(max_requested_amount_cents) as max_requested_amount_cents,
        count(distinct hour)::smallint as hours_present
    from {{ ref('fct_authorizations') }}
    group by reference_date, batch_id, load_id
),

peak_hours as (
    select distinct on (reference_date)
        reference_date, hour as peak_hour, hour_total as peak_hour_count
    from (
        select reference_date, hour, sum(authorization_count) as hour_total
        from {{ ref('fct_authorizations') }}
        group by reference_date, hour
    ) as hourly
    order by reference_date, hour_total desc, hour
),

rules as (
    select rule_version, effective_from, effective_to, threshold
    from {{ ref('alert_rules') }}
    where metric = 'decline_rate'
),

rated as (
    select
        facts.*,
        round(facts.approved_count::numeric / nullif(facts.total_count, 0), 6) as approval_rate,
        round(
            facts.declined_count::numeric / nullif(facts.approved_count + facts.declined_count, 0), 6
        ) as decline_rate,
        round(facts.timeout_count::numeric / nullif(facts.total_count, 0), 6) as timeout_rate,
        round(facts.authorized_amount_cents::numeric / nullif(facts.approved_count, 0) / 100, 2)
            as average_ticket_brl,
        sum(facts.total_count) over (
            partition by date_trunc('month', facts.reference_date) order by facts.reference_date
        ) as month_to_date_count,
        sum(facts.total_count) over (
            partition by date_trunc('year', facts.reference_date) order by facts.reference_date
        ) as year_to_date_count,
        sum(facts.authorized_amount_cents) over (
            partition by date_trunc('month', facts.reference_date) order by facts.reference_date
        ) as month_to_date_authorized_amount_cents,
        round(avg(facts.total_count) over last_week, 1) as moving_average_total_count,
        round(avg(facts.approved_count) over last_week, 1) as moving_average_approved_count,
        round(avg(facts.declined_count) over last_week, 1) as moving_average_declined_count,
        (count(*) over last_week)::smallint as moving_average_days
    from facts
    window last_week as (
        order by facts.reference_date
        range between interval '{{ var("moving_average_days") - 1 }} days' preceding and current row
    )
),

-- Rank of each day in its year among the days published up to it, as the
-- report showed it on that date (1 = busiest so far). Ties share a rank.
year_ranks as (
    select
        day.reference_date,
        1 + count(earlier.reference_date) filter (where earlier.total_count > day.total_count)
            as year_to_date_volume_rank
    from facts as day
    left join facts as earlier
        on date_trunc('year', earlier.reference_date) = date_trunc('year', day.reference_date)
        and earlier.reference_date <= day.reference_date
    group by day.reference_date
)

select
    rated.reference_date,
    rated.batch_id,
    rated.load_id,
    rated.total_count,
    rated.approved_count,
    rated.declined_count,
    rated.timeout_count,
    rated.requested_amount_cents,
    rated.authorized_amount_cents,
    rated.declined_amount_cents,
    rated.timeout_amount_cents,
    rated.max_requested_amount_cents,
    rated.approval_rate,
    rated.decline_rate,
    rated.timeout_rate,
    rated.average_ticket_brl,
    rated.hours_present,
    published.missing_hours,
    peak_hours.peak_hour::smallint as peak_hour,
    peak_hours.peak_hour_count,
    rated.month_to_date_count,
    rated.year_to_date_count,
    rated.month_to_date_authorized_amount_cents,
    year_ranks.year_to_date_volume_rank::integer as year_to_date_volume_rank,
    rated.moving_average_total_count,
    rated.moving_average_approved_count,
    rated.moving_average_declined_count,
    rated.moving_average_days,
    previous_week.total_count as previous_week_total_count,
    round(rated.total_count::numeric / nullif(previous_week.total_count, 0) - 1, 6)
        as change_vs_previous_week,
    rules.rule_version as decline_rule_version,
    rules.threshold as decline_rate_threshold,
    coalesce(rated.decline_rate > rules.threshold, false) as is_decline_alert,
    published.accepted_at,
    published.decision_dag_id,
    published.decision_dag_run_id,
    published.decision_code_revision,
    current_timestamp as published_at
from rated
inner join {{ ref('published_batches') }} as published
    on published.batch_id = rated.batch_id
inner join peak_hours
    on peak_hours.reference_date = rated.reference_date
inner join year_ranks
    on year_ranks.reference_date = rated.reference_date
left join facts as previous_week
    on previous_week.reference_date = rated.reference_date - 7
left join rules
    on rated.reference_date >= rules.effective_from
    and (rules.effective_to is null or rated.reference_date <= rules.effective_to)
