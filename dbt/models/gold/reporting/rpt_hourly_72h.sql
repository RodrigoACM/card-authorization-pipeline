-- Hourly curve of the 72 hours that end with the last hour of the reference
-- date, by brand and card variant. All 72 hours appear: an hour with no
-- records at all, or of a day that was not published, has is_missing_hour =
-- true and null counts, so it is shown as missing data, never as zero volume.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

hours as (
    select generated as hour_start
    from context
    cross join generate_series(
        (context.reference_date - 2)::timestamp,
        context.reference_date::timestamp + interval '23 hours',
        interval '1 hour'
    ) as generated
),

grid as (
    select hours.hour_start, brands.brand, brands.brand_rank,
           variants.card_variant, variants.card_variant_label, variants.variant_rank
    from hours
    cross join {{ ref('dim_brand') }} as brands
    cross join {{ ref('dim_card_variant') }} as variants
),

facts as (
    select
        hour_start, brand, card_variant,
        sum(authorization_count) as total_count,
        sum(approved_count) as approved_count,
        sum(declined_count) as declined_count,
        sum(timeout_count) as timeout_count,
        sum(authorized_amount_cents) as authorized_amount_cents
    from {{ ref('fct_authorizations') }}
    where reference_date >= (select reference_date - 2 from context)
    group by hour_start, brand, card_variant
),

hours_present as (
    select distinct hour_start from facts
)

select
    grid.hour_start,
    grid.hour_start::date as calendar_date,
    extract(hour from grid.hour_start)::smallint as hour,
    (row_number() over (
        partition by grid.brand, grid.card_variant order by grid.hour_start
    ))::smallint as hour_sequence,
    grid.brand,
    grid.brand_rank,
    grid.card_variant,
    grid.card_variant_label,
    grid.variant_rank,
    hours_present.hour_start is null as is_missing_hour,
    case when hours_present.hour_start is not null then coalesce(facts.total_count, 0) end as total_count,
    case when hours_present.hour_start is not null then coalesce(facts.approved_count, 0) end as approved_count,
    case when hours_present.hour_start is not null then coalesce(facts.declined_count, 0) end as declined_count,
    case when hours_present.hour_start is not null then coalesce(facts.timeout_count, 0) end as timeout_count,
    case when hours_present.hour_start is not null
        then round(coalesce(facts.authorized_amount_cents, 0) / 100.0, 2) end as authorized_amount_brl
from grid
left join hours_present
    on hours_present.hour_start = grid.hour_start
left join facts
    on facts.hour_start = grid.hour_start
    and facts.brand = grid.brand
    and facts.card_variant = grid.card_variant
