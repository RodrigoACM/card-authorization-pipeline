-- The hourly side of the daily report, for Tableau: one row per hour, brand and
-- card variant over the 72 hours that end with the reference date. It feeds the
-- 72-hour curve and the reference-day detail by brand and variant (volume,
-- shares, average ticket).
--
-- It relates to rpt_daily_report on hour_date = calendar_date inside one Tableau
-- data source, so every column has a name of its own (no clash with the day
-- table). A missing hour keeps null counts, never zeros.
with context as (
    select reference_date from {{ ref('rpt_report_context') }}
),

daily as (
    select * from {{ ref('fct_daily_authorizations') }}
)

select
    hours.hour_start,
    hours.calendar_date as hour_date,
    hours.calendar_date = context.reference_date as is_reference_date_hour,
    hours.hour as hour_of_day,
    lpad(hours.hour::text, 2, '0') || 'h' as hour_label,
    hours.hour_sequence,
    -- The day each hour belongs to, as the curve's panel labels.
    to_char(hours.calendar_date, 'Dy - DD/MM') as hour_day_label,
    case when daily.reference_date is not null
        then 'Total: ' || to_char(round(daily.total_count / 1000.0), 'FM999,990') || 'k ('
            || to_char(daily.approval_rate * 100, 'FM990.0') || '% approved)'
        else 'Not published' end as hour_day_total_label,
    case when daily.reference_date is not null
        then 'Peak: ' || lpad(daily.peak_hour::text, 2, '0') || 'h-'
            || lpad(((daily.peak_hour + 1) % 24)::text, 2, '0') || 'h · '
            || to_char(daily.peak_hour_count, 'FM999,999,990')
        else ' ' end as hour_day_peak_label,
    hours.brand,
    hours.brand_rank,
    hours.card_variant,
    hours.card_variant_label,
    hours.variant_rank,
    hours.brand || ' · ' || hours.card_variant_label as brand_variant_label,
    -- Display names for the brand and variant section: the brand as one word
    -- with a lowercase "card", and the top tier as each brand's own product
    -- (Black is Blastercard's, Infinite is Viva's). The average ticket and the
    -- variant share keep the two together as Black/Infinite (card_variant).
    case hours.brand when 'Blaster Card' then 'Blastercard' else hours.brand end as brand_display_label,
    case when hours.card_variant = 'Black/Infinite'
        then case hours.brand when 'Viva' then 'Infinite' else 'Black' end
        else hours.card_variant end as brand_variant_product_label,
    hours.is_missing_hour,
    hours.total_count as hour_total_count,
    hours.approved_count as hour_approved_count,
    hours.declined_count + hours.timeout_count as hour_not_approved_count,
    hours.authorized_amount_brl as hour_authorized_amount_brl
from {{ ref('rpt_hourly_72h') }} as hours
cross join context
left join daily
    on daily.reference_date = hours.calendar_date
