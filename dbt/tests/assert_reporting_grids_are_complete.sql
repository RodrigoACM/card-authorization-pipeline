{{ config(tags=['gold']) }}
-- The reporting grids always hold every slot, so missing data shows as
-- missing instead of disappearing: 8 days and 72 hours for each brand and
-- variant, and every day of both month-to-date periods for each of them.
with expected as (
    select
        (select count(*) from {{ ref('dim_brand') }})
        * (select count(*) from {{ ref('dim_card_variant') }}) as slots,
        (select count(*) from {{ ref('rpt_report_context') }}) as has_context
),

checks as (
    select 'rpt_eight_days' as view_name, count(*) as row_count, 8 * max(slots) as expected_rows
    from {{ ref('rpt_eight_days') }}, expected
    union all
    select 'rpt_hourly_72h', count(*), 72 * max(slots)
    from {{ ref('rpt_hourly_72h') }}, expected
    union all
    select 'rpt_month_to_date', count(*), max(slots) * (
        (select count(distinct calendar_date) from {{ ref('rpt_month_to_date') }} where period = 'current')
        + (select count(distinct calendar_date) from {{ ref('rpt_month_to_date') }} where period = 'previous_year')
    )
    from {{ ref('rpt_month_to_date') }}, expected
)

select checks.*
from checks, expected
where expected.has_context = 1
    and checks.row_count <> checks.expected_rows
