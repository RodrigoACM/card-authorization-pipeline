-- Day detail by brand and card variant for every published day: counts,
-- authorized and declined amounts, and the weighted average ticket. Tableau
-- shows the reference date by default (is_reference_date) and can open any
-- other published day.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

facts as (
    select
        reference_date, brand, card_variant,
        sum(authorization_count) as total_count,
        sum(approved_count) as approved_count,
        sum(declined_count) as declined_count,
        sum(timeout_count) as timeout_count,
        sum(authorized_amount_cents) as authorized_amount_cents,
        sum(declined_amount_cents) as declined_amount_cents,
        max(max_requested_amount_cents) as max_requested_amount_cents
    from {{ ref('fct_authorizations') }}
    group by reference_date, brand, card_variant
),

grid as (
    select daily.reference_date, brands.brand, brands.brand_rank,
           variants.card_variant, variants.card_variant_label, variants.variant_rank
    from {{ ref('fct_daily_authorizations') }} as daily
    cross join {{ ref('dim_brand') }} as brands
    cross join {{ ref('dim_card_variant') }} as variants
)

select
    grid.reference_date,
    grid.reference_date = context.reference_date as is_reference_date,
    grid.brand,
    grid.brand_rank,
    grid.card_variant,
    grid.card_variant_label,
    grid.variant_rank,
    coalesce(facts.total_count, 0) as total_count,
    coalesce(facts.approved_count, 0) as approved_count,
    coalesce(facts.declined_count, 0) as declined_count,
    coalesce(facts.timeout_count, 0) as timeout_count,
    round(coalesce(facts.authorized_amount_cents, 0) / 100.0, 2) as authorized_amount_brl,
    round(coalesce(facts.declined_amount_cents, 0) / 100.0, 2) as declined_amount_brl,
    round(facts.max_requested_amount_cents / 100.0, 2) as max_requested_amount_brl,
    round(facts.authorized_amount_cents::numeric / nullif(facts.approved_count, 0) / 100, 2)
        as average_ticket_brl
from grid
cross join context
left join facts
    on facts.reference_date = grid.reference_date
    and facts.brand = grid.brand
    and facts.card_variant = grid.card_variant
