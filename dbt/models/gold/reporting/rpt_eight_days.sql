-- Approved and declined authorizations of the eight days that end on the
-- reference date, by brand and card variant. Every day appears: a day that
-- was not published has is_published = false and null counts, never zeros.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

days as (
    select (context.reference_date - offset_days)::date as calendar_date
    from context
    cross join generate_series(0, 7) as offset_days
),

grid as (
    select days.calendar_date, brands.brand, brands.brand_rank,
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
    where reference_date >= (select reference_date - 7 from context)
    group by reference_date, brand, card_variant
)

select
    grid.calendar_date,
    to_char(grid.calendar_date, 'Dy DD/MM') as day_label,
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
        then round(coalesce(facts.declined_amount_cents, 0) / 100.0, 2) end as declined_amount_brl,
    daily.decline_rate as day_decline_rate,
    daily.decline_rate_threshold,
    daily.decline_rule_version,
    daily.is_decline_alert
from grid
left join {{ ref('fct_daily_authorizations') }} as daily
    on daily.reference_date = grid.calendar_date
left join facts
    on facts.reference_date = grid.calendar_date
    and facts.brand = grid.brand
    and facts.card_variant = grid.card_variant
