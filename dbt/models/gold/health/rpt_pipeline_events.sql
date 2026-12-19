-- Pipeline event log for Tableau: every Bronze load, quality decision,
-- review, Gold publication, and 07:00 arrival check, newest first in the
-- dashboard. severity is ok, warning (needs a look), or error (the day is not
-- published or something failed).
with events as (
    select
        'load-' || load_id as event_id,
        coalesce(finished_at, started_at) as event_at,
        reference_date,
        batch_id,
        load_id,
        'bronze_load' as event_type,
        status as outcome,
        case status when 'loaded' then 'ok' when 'failed' then 'error' else 'warning' end as severity,
        coalesce(
            error_message,
            to_char(loaded_row_count, 'FM999,999,999,990') || ' rows, '
                || to_char(loaded_authorization_count, 'FM999,999,999,990') || ' authorizations'
        ) as detail,
        dag_id,
        dag_run_id
    from {{ source('audit', 'batch_loads') }}

    union all

    select
        'quality-' || result_id,
        checked_at,
        reference_date,
        batch_id,
        load_id,
        'quality_decision',
        outcome,
        case outcome when 'accepted' then 'ok' when 'pending_review' then 'warning' else 'error' end,
        coalesce(
            nullif(array_to_string(rejection_reasons, ', '), ''),
            'volume ' || to_char(total_volume, 'FM999,999,999,990') || coalesce(', ratio ' || round(volume_ratio, 2), '')
        ),
        dag_id,
        dag_run_id
    from {{ source('audit', 'batch_quality_results') }}

    union all

    select
        'review-' || review_id,
        coalesce(responded_at, recorded_at),
        reference_date,
        batch_id,
        load_id,
        'review',
        decision,
        case decision when 'approved' then 'ok' else 'error' end,
        review_reason || coalesce(' by ' || reviewer, '') || coalesce(': ' || comment, ''),
        dag_id,
        dag_run_id
    from {{ source('audit', 'batch_reviews') }}

    union all

    select
        'publication-' || publication_id,
        published_at,
        reference_date,
        batch_id,
        load_id,
        'publication',
        case when is_decline_alert then 'published_with_alert' else 'published' end,
        case alert_status when 'not_needed' then 'ok' when 'sent' then 'warning'
            when 'suppressed' then 'warning' else 'error' end,
        'decline rate ' || round(decline_rate * 100, 1) || '% vs ' || round(decline_rate_threshold * 100)
            || '% (' || decline_rule_version || '), alert email ' || alert_status
            || case when is_backfill then ' (backfill)'
                when alert_status = 'suppressed' then ' (already emailed for these bytes)'
                else '' end,
        dag_id,
        dag_run_id
    from {{ source('audit', 'batch_publications') }}

    union all

    select
        'arrival-' || check_id,
        checked_at,
        reference_date,
        batch_id,
        load_id,
        'arrival_check',
        outcome,
        case outcome when 'complete' then 'ok' when 'pending_review' then 'warning' else 'error' end,
        detail,
        dag_id,
        dag_run_id
    from {{ source('audit', 'arrival_checks') }}
)

select
    event_id,
    event_at,
    reference_date,
    batch_id,
    load_id,
    event_type,
    case event_type
        when 'bronze_load' then 'Bronze load'
        when 'quality_decision' then 'Quality decision'
        when 'review' then 'Review'
        when 'publication' then 'Publication'
        else 'Arrival check'
    end as event_label,
    outcome,
    severity,
    detail,
    dag_id,
    dag_run_id,
    -- The dashboard lists the latest events: newest first, with short labels.
    row_number() over (order by event_at desc, event_id desc) as event_recency,
    row_number() over (order by event_at desc, event_id desc) <= 14 as is_latest_event,
    to_char(event_at at time zone 'America/Sao_Paulo', 'DD/MM HH24:MI') as event_at_label,
    to_char(reference_date, 'DD/MM/YYYY') as reference_date_label,
    ((select max(calendar_date) from {{ ref('rpt_pipeline_days') }}) - reference_date) as event_days_before_last
from events
