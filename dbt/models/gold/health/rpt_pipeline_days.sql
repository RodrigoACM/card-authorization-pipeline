-- Pipeline health by calendar day, for Tableau: one row per day from the
-- first to the last day the pipeline has seen (loads and arrival checks),
-- with the latest load, its quality decision, review, publication, and the
-- 07:00 arrival check. pipeline_status says where the day stands now:
--
--   published, published_with_alert   in Gold (the alert is a decline spike in valid data)
--   pending_review, awaiting_decision,
--   accepted_not_published, loading    waiting for a person or for the pipeline
--   rejected, load_failed, missing     blocked: the day is not published
--   no_batch                           nothing arrived and no arrival check ran
--
-- These are live views over the audit tables, so a rejected or held batch
-- shows up at once. Arrays are flattened to text because Tableau does not
-- read PostgreSQL arrays.
with loads as (
    select * from {{ source('audit', 'batch_loads') }}
    where reference_date is not null
),

latest_loads as (
    select distinct on (reference_date) *
    from loads
    order by reference_date, started_at desc, load_id desc
),

load_attempts as (
    select
        reference_date,
        count(*) as load_attempts,
        count(*) filter (where status = 'failed') as failed_load_attempts
    from loads
    group by reference_date
),

latest_decisions as (
    select distinct on (batch_id) *
    from {{ source('audit', 'batch_quality_results') }}
    order by batch_id, checked_at desc, result_id desc
),

latest_reviews as (
    select distinct on (batch_id) *
    from {{ source('audit', 'batch_reviews') }}
    order by batch_id, recorded_at desc, review_id desc
),

latest_publications as (
    select distinct on (load_id) *
    from {{ source('audit', 'batch_publications') }}
    order by load_id, published_at desc, publication_id desc
),

latest_arrivals as (
    select distinct on (reference_date) *
    from {{ source('audit', 'arrival_checks') }}
    order by reference_date, checked_at desc, check_id desc
),

bounds as (
    select min(reference_date) as first_date, max(reference_date) as last_date
    from (
        select reference_date from loads
        union all
        select reference_date from {{ source('audit', 'arrival_checks') }}
    ) as seen
),

days as (
    select dates.calendar_date, dates.weekday_name, dates.is_holiday, dates.holiday_name,
           dates.comparison_group, dates.calendar_event
    from {{ ref('dim_date') }} as dates
    cross join bounds
    where dates.calendar_date between bounds.first_date and bounds.last_date
),

joined as (
    select
        days.*,
        loads.batch_id,
        loads.load_id,
        loads.status as load_status,
        loads.started_at as load_started_at,
        loads.finished_at as load_finished_at,
        loads.loaded_row_count,
        loads.loaded_authorization_count,
        loads.error_message as load_error_message,
        attempts.load_attempts,
        attempts.failed_load_attempts,
        -- Only a decision about the latest load counts; an older one is stale.
        decisions.outcome as quality_outcome,
        decisions.rejection_reasons,
        decisions.quarantined_row_count,
        decisions.decline_rate as checked_decline_rate,
        decisions.total_volume,
        decisions.expected_volume,
        decisions.volume_ratio,
        decisions.checked_at as decided_at,
        reviews.review_reason,
        reviews.decision as review_decision,
        reviews.reviewer,
        reviews.comment as review_comment,
        reviews.responded_at as reviewed_at,
        gold.reference_date is not null as is_published,
        gold.is_decline_alert,
        gold.decline_rate,
        gold.decline_rate_threshold,
        gold.decline_rule_version,
        publications.published_at,
        publications.alert_status,
        arrivals.outcome as arrival_outcome,
        arrivals.detail as arrival_detail,
        arrivals.checked_at as arrival_checked_at
    from days
    left join latest_loads as loads
        on loads.reference_date = days.calendar_date
    left join load_attempts as attempts
        on attempts.reference_date = days.calendar_date
    left join latest_decisions as decisions
        on decisions.batch_id = loads.batch_id
        and decisions.load_id = loads.load_id
    left join latest_reviews as reviews
        on reviews.batch_id = loads.batch_id
        and reviews.load_id = loads.load_id
    left join {{ ref('fct_daily_authorizations') }} as gold
        on gold.reference_date = days.calendar_date
        and gold.load_id = loads.load_id
    left join latest_publications as publications
        on publications.load_id = loads.load_id
    left join latest_arrivals as arrivals
        on arrivals.reference_date = days.calendar_date
),

classified as (
    select
        joined.*,
        case
            when load_id is null and arrival_outcome is not null then 'missing'
            when load_id is null then 'no_batch'
            when load_status = 'running' then 'loading'
            when load_status = 'failed' then 'load_failed'
            when quality_outcome is null then 'awaiting_decision'
            when quality_outcome = 'pending_review' then 'pending_review'
            when quality_outcome = 'rejected' then 'rejected'
            when not is_published then 'accepted_not_published'
            when is_decline_alert then 'published_with_alert'
            else 'published'
        end as pipeline_status
    from joined
)

select
    calendar_date,
    weekday_name,
    is_holiday,
    holiday_name,
    comparison_group,
    calendar_event,
    pipeline_status,
    case
        when pipeline_status = 'published' then 'Published'
        when pipeline_status = 'published_with_alert' then 'Published with alert'
        when pipeline_status in ('pending_review', 'awaiting_decision', 'accepted_not_published', 'loading')
            then 'Waiting'
        when pipeline_status in ('rejected', 'load_failed', 'missing') then 'Blocked'
        else 'No data'
    end as status_group,
    case pipeline_status
        when 'published' then 1
        when 'published_with_alert' then 2
        when 'accepted_not_published' then 3
        when 'awaiting_decision' then 4
        when 'loading' then 5
        when 'pending_review' then 6
        when 'rejected' then 7
        when 'load_failed' then 8
        when 'missing' then 9
        else 10
    end as status_sort,
    batch_id,
    load_id,
    coalesce(load_attempts, 0) as load_attempts,
    coalesce(failed_load_attempts, 0) as failed_load_attempts,
    load_status,
    load_started_at,
    load_finished_at,
    round(extract(epoch from load_finished_at - load_started_at)::numeric, 1) as load_duration_seconds,
    loaded_row_count,
    loaded_authorization_count,
    load_error_message,
    quality_outcome,
    nullif(array_to_string(rejection_reasons, ', '), '') as rejection_reasons,
    quarantined_row_count,
    checked_decline_rate,
    total_volume,
    expected_volume,
    volume_ratio,
    decided_at,
    review_reason,
    review_decision,
    reviewer,
    review_comment,
    reviewed_at,
    is_published,
    coalesce(is_decline_alert, false) as is_decline_alert,
    decline_rate,
    decline_rate_threshold,
    decline_rule_version,
    published_at,
    alert_status,
    round(extract(epoch from published_at - load_started_at)::numeric / 60, 1)
        as minutes_load_to_publication,
    extract(epoch from published_at - load_started_at)::integer as seconds_load_to_publication,
    arrival_outcome,
    arrival_detail,
    arrival_checked_at,

    -- For the Pipeline Health dashboard: the calendar grid, the last-30-days
    -- window, the day of the month for the calendar squares, and the latest
    -- day and the latest publication as ready-made labels.
    date_trunc('week', calendar_date)::date as week_start,
    extract(isodow from calendar_date)::smallint as weekday_number,
    to_char(calendar_date, 'Dy') as weekday_short,
    to_char(date_trunc('week', calendar_date), 'DD Mon') as week_label,
    ((date_trunc('week', max(calendar_date) over ())::date - date_trunc('week', calendar_date)::date) / 7)::integer
        as weeks_before_last,
    max(calendar_date) over () - calendar_date as days_before_last,
    calendar_date > max(calendar_date) over () - 30 as is_last_30_days,
    date_trunc('week', calendar_date) >= date_trunc('week', max(calendar_date) over ()) - interval '15 weeks'
        as is_last_16_weeks,
    to_char(calendar_date, 'FMDD') as day_of_month,
    to_char(calendar_date, 'Mon YY') as month_label,
    ((extract(year from max(calendar_date) over ()) - extract(year from calendar_date)) * 12
        + extract(month from max(calendar_date) over ()) - extract(month from calendar_date))::integer
        as months_before_last,
    case when calendar_date = max(calendar_date) over () then
        case pipeline_status
            when 'published' then 'Published'
            when 'published_with_alert' then 'Published with alert'
            when 'pending_review' then 'Waiting for review'
            when 'awaiting_decision' then 'Waiting for the quality decision'
            when 'accepted_not_published' then 'Accepted, not published yet'
            when 'loading' then 'Loading'
            when 'rejected' then 'Rejected'
            when 'load_failed' then 'Load failed'
            when 'missing' then 'Missing'
            else 'No batch'
        end
    end as latest_status_label,
    max(calendar_date) over () as report_last_date,
    to_char(max(calendar_date) over (), 'Mon FMDD, YYYY') as report_last_date_label,
    to_char(max(published_at) over () at time zone 'America/Sao_Paulo', 'DD/MM/YYYY HH24:MI')
        as last_published_at_label
from classified
