-- Month to date against the same month of the previous year, up to the same
-- cut-off day: for a reference date of 2027-02-13, February 1-13, 2027 and
-- February 1-13, 2026. Grain: period x day x brand x card variant. A day that
-- was not published has is_published = false and null counts.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

periods as (
    select
        'current' as period,
        date_trunc('month', reference_date)::date as period_start,
        reference_date as period_end
    from context
    union all
    select
        'previous_year',
        (date_trunc('month', reference_date) - interval '1 year')::date,
        (reference_date - interval '1 year')::date
    from context
),

days as (
    select periods.period, periods.period_start, generated::date as calendar_date
    from periods
    cross join generate_series(periods.period_start, periods.period_end, interval '1 day') as generated
),

grid as (
    select days.*, brands.brand, brands.brand_rank,
           variants.card_variant, variants.card_variant_label, variants.variant_rank
    from days
    cross join {{ ref('dim_brand') }} as brands
    cross join {{ ref('dim_card_variant') }} as variants
),

facts as (
    select
        reference_date, brand, card_variant,
        sum(authorization_count) as total_count,
        sum(approved_count) as approved_count,
        sum(declined_count) as declined_count,
        sum(timeout_count) as timeout_count,
        sum(authorized_amount_cents) as authorized_amount_cents,
        sum(declined_amount_cents) as declined_amount_cents
    from {{ ref('fct_authorizations') }}
    where reference_date in (select calendar_date from days)
    group by reference_date, brand, card_variant
)

select
    grid.period,
    to_char(grid.period_start, 'FMMonth YYYY') as period_label,
    grid.calendar_date,
    extract(day from grid.calendar_date)::smallint as day_of_month,
    grid.brand,
    grid.brand_rank,
    grid.card_variant,
    grid.card_variant_label,
    grid.variant_rank,
    daily.reference_date is not null as is_published,
    case when daily.reference_date is not null then coalesce(facts.total_count, 0) end as total_count,
    case when daily.reference_date is not null then coalesce(facts.approved_count, 0) end as approved_count,
    case when daily.reference_date is not null then coalesce(facts.declined_count, 0) end as declined_count,
    case when daily.reference_date is not null then coalesce(facts.timeout_count, 0) end as timeout_count,
    case when daily.reference_date is not null
        then round(coalesce(facts.authorized_amount_cents, 0) / 100.0, 2) end as authorized_amount_brl,
    case when daily.reference_date is not null
        then round(coalesce(facts.declined_amount_cents, 0) / 100.0, 2) end as declined_amount_brl
from grid
left join {{ ref('fct_daily_authorizations') }} as daily
    on daily.reference_date = grid.calendar_date
left join facts
    on facts.reference_date = grid.calendar_date
    and facts.brand = grid.brand
    and facts.card_variant = grid.card_variant
