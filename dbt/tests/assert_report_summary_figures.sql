{{ config(tags=['gold']) }}
-- The summary figures agree with the days and hours they summarize.
with daily as (
    select * from {{ ref('fct_daily_authorizations') }}
),

context as (
    select * from {{ ref('rpt_report_context') }}
),

hourly as (
    select reference_date, hour, sum(authorization_count) as hour_total
    from {{ ref('fct_authorizations') }}
    group by reference_date, hour
),

problems as (
    -- Month and year to date are the sums of the published days so far.
    select 'month_to_date' as problem, day.reference_date
    from daily as day
    where day.month_to_date_count <> (
        select sum(other.total_count) from daily as other
        where date_trunc('month', other.reference_date) = date_trunc('month', day.reference_date)
            and other.reference_date <= day.reference_date
    )
    union all
    select 'year_to_date', day.reference_date
    from daily as day
    where day.year_to_date_count <> (
        select sum(other.total_count) from daily as other
        where date_trunc('year', other.reference_date) = date_trunc('year', day.reference_date)
            and other.reference_date <= day.reference_date
    )
    union all
    -- The peak hour holds the day's largest hourly volume.
    select 'peak_hour', day.reference_date
    from daily as day
    where day.peak_hour_count <> (
        select max(hour_total) from hourly where hourly.reference_date = day.reference_date
    )
    union all
    -- The reference day's rank matches the day ranking view.
    select 'year_rank', context.reference_date
    from context
    inner join {{ ref('rpt_day_ranking') }} as ranking
        on ranking.reference_date = context.reference_date
    where ranking.volume_rank <> context.year_to_date_volume_rank
    union all
    -- The year's busiest day is the largest day in the ranking.
    select 'year_busiest_day', context.reference_date
    from context
    where context.year_busiest_day_count <> (select max(total_count) from {{ ref('rpt_day_ranking') }})
        or context.total_count > context.year_busiest_day_count
        or context.peak_hour_count > context.year_busiest_hour_count
    union all
    -- The projected month adds the projections to the month to date.
    select 'projected_month', summary.reference_date
    from {{ ref('rpt_month_summary') }} as summary
    where summary.projected_month_count is not null
        and summary.projected_month_count <> summary.month_to_date_count + (
            select coalesce(sum(projected_total_count), 0)
            from {{ ref('rpt_month_daily') }} where is_projection
        )
)

select * from problems
