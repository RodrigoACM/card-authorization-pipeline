{{ config(materialized='ephemeral') }}

-- Every Bronze record with its reference data and the row-level quality
-- problems found in it. An empty array means the record itself is valid.
with records as (
    select *
    from {{ source('bronze', 'authorization_records') }}
),

grain as (
    select
        batch_id,
        record_number,
        count(*) over (
            partition by batch_id, hour, brand, card_variant, response_code
        ) as rows_in_grain
    from records
)

select
    records.batch_id,
    records.record_number,
    records.load_id,
    records.content_sha256,
    records.format_version,
    records.reference_date,
    records.hour,
    records.brand,
    records.card_variant,
    variants.card_variant_label,
    variants.variant_rank,
    records.response_code,
    codes.response_description,
    records.status,
    records.authorization_count,
    records.requested_amount_cents,
    records.max_requested_amount_cents,
    records.loaded_at,
    array_remove(array[
        case when records.format_version is distinct from {{ var('expected_format_version') }}
            then 'unsupported_format_version' end,
        case when records.batch_id is distinct from 'authorizations-' || to_char(records.reference_date, 'YYYY-MM-DD')
            then 'reference_date_mismatch' end,
        case when records.hour is null or records.hour not between 0 and 23
            then 'invalid_hour' end,
        case when records.brand is null or records.brand not in ('Viva', 'Blaster Card')
            then 'unknown_brand' end,
        case when variants.card_variant is null
            then 'unknown_card_variant' end,
        case when codes.response_code is null
            then 'unknown_response_code' end,
        case when codes.response_code is not null and records.status is distinct from codes.expected_status
            then 'status_mismatch' end,
        case when records.authorization_count is null or records.authorization_count <= 0
            then 'non_positive_count' end,
        case when records.requested_amount_cents is null or records.requested_amount_cents < 0
                or records.max_requested_amount_cents is null or records.max_requested_amount_cents < 0
            then 'invalid_amount' end,
        case when records.status = 'approved' and records.requested_amount_cents = 0
            then 'approved_zero_amount' end,
        case when records.max_requested_amount_cents > records.requested_amount_cents
                or records.max_requested_amount_cents::numeric * records.authorization_count
                    < records.requested_amount_cents
            then 'inconsistent_max_amount' end,
        case when grain.rows_in_grain > 1
            then 'duplicate_grain' end
    ], null) as record_issues
from records
inner join grain
    on grain.batch_id = records.batch_id
    and grain.record_number = records.record_number
left join {{ ref('card_variants') }} as variants
    on variants.card_variant = records.card_variant
left join {{ ref('response_codes') }} as codes
    on codes.response_code = records.response_code
