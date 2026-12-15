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
)

select
    hours.hour_start,
    hours.calendar_date as hour_date,
    hours.calendar_date = context.reference_date as is_reference_date_hour,
    hours.hour as hour_of_day,
    lpad(hours.hour::text, 2, '0') || 'h' as hour_label,
    hours.hour_sequence,
    hours.brand,
    hours.brand_rank,
    hours.card_variant,
    hours.card_variant_label,
    hours.variant_rank,
    hours.brand || ' · ' || hours.card_variant_label as brand_variant_label,
    hours.is_missing_hour,
    hours.total_count as hour_total_count,
    hours.approved_count as hour_approved_count,
    hours.declined_count + hours.timeout_count as hour_not_approved_count,
    hours.authorized_amount_brl as hour_authorized_amount_brl
from {{ ref('rpt_hourly_72h') }} as hours
cross join context
