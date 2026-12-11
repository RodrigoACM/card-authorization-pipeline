{{ config(tags=['gold']) }}
-- The reporting grids always hold every slot, so missing data shows as
-- missing instead of disappearing: the recent days, 72 hours for each brand
-- and variant, and every day of the reference month.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

slots as (
    select (select count(*) from {{ ref('dim_brand') }})
        * (select count(*) from {{ ref('dim_card_variant') }}) as slots
),

checks as (
    select 'rpt_recent_days' as view_name,
        (select count(*) from {{ ref('rpt_recent_days') }}) as row_count,
        {{ var('recent_days_window') }}::bigint as expected_rows
    union all
    select 'rpt_hourly_72h',
        (select count(*) from {{ ref('rpt_hourly_72h') }}),
        72 * (select slots from slots)
    union all
    select 'rpt_month_daily',
        (select count(*) from {{ ref('rpt_month_daily') }}),
        (select extract(day from date_trunc('month', reference_date) + interval '1 month - 1 day')::bigint
         from context)
)

select checks.*
from checks
where exists (select 1 from context)
    and checks.row_count <> checks.expected_rows
