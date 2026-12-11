-- One row per published day: totals, rates, weighted average ticket, and the
-- decline-rate rule in effect on the reference date. The rule comes from the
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
            as average_ticket_brl
    from facts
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
left join rules
    on rated.reference_date >= rules.effective_from
    and (rules.effective_to is null or rated.reference_date <= rules.effective_to)
