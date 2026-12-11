-- Volume of each valid batch against its expected volume.
--
-- Expected volume: the median total volume of the most recent previous days
-- in the same comparison group (same weekday, with Sundays and holidays
-- together), up to volume_baseline_days of them. Only days that may be
-- published count: a day whose latest quality decision is rejected or pending
-- review is left out, so a low-volume day never lowers the baseline of the
-- days after it. With fewer than volume_baseline_min_days comparable days the
-- check is skipped and the batch is not held.
with summary as (
    select * from {{ ref('daily_summary') }}
),

latest_decisions as (
    select distinct on (batch_id) batch_id, outcome
    from {{ source('audit', 'batch_quality_results') }}
    order by batch_id, checked_at desc, result_id desc
),

eligible as (
    select summary.reference_date, summary.comparison_group, summary.total_count
    from summary
    left join latest_decisions
        on latest_decisions.batch_id = summary.batch_id
    where coalesce(latest_decisions.outcome, 'accepted') = 'accepted'
),

checked as (
    select
        summary.batch_id,
        summary.reference_date,
        summary.comparison_group,
        summary.total_count as total_volume,
        baseline.baseline_days,
        baseline.expected_volume
    from summary
    left join lateral (
        select
            count(*) as baseline_days,
            percentile_cont(0.5) within group (order by recent.total_count) as expected_volume
        from (
            select eligible.total_count
            from eligible
            where eligible.comparison_group = summary.comparison_group
                and eligible.reference_date < summary.reference_date
            order by eligible.reference_date desc
            limit {{ var('volume_baseline_days') }}
        ) as recent
    ) as baseline on true
)

select
    batch_id,
    reference_date,
    comparison_group,
    total_volume,
    baseline_days::smallint as baseline_days,
    case when baseline_days >= {{ var('volume_baseline_min_days') }}
        then round(expected_volume::numeric, 1) end as expected_volume,
    case when baseline_days >= {{ var('volume_baseline_min_days') }}
        then round(total_volume / expected_volume::numeric, 6) end as volume_ratio,
    {{ var('low_volume_max_ratio') }}::numeric as low_volume_max_ratio,
    coalesce(
        baseline_days >= {{ var('volume_baseline_min_days') }}
            and total_volume <= {{ var('low_volume_max_ratio') }} * expected_volume,
        false
    ) as is_low_volume
from checked
