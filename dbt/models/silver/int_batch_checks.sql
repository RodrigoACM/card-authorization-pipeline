{{ config(materialized='ephemeral') }}

-- Batch-level reconciliation of Bronze against the manifest recorded by the
-- load that wrote it, plus the record-level problems found in the batch.
with records as (
    select * from {{ ref('int_authorization_records_checked') }}
),

by_batch as (
    select
        batch_id,
        min(reference_date) as reference_date,
        min(load_id) as load_id,
        count(distinct load_id) as load_count,
        count(distinct content_sha256) as content_count,
        min(content_sha256) as content_sha256,
        count(*) as bronze_row_count,
        sum(authorization_count) as bronze_authorization_count,
        sum(requested_amount_cents) as bronze_requested_amount_cents,
        count(*) filter (where cardinality(record_issues) > 0) as invalid_record_count,
        count(distinct hour) filter (where hour between 0 and 23) as hours_present,
        array_agg(distinct hour) filter (where hour between 0 and 23) as hours
    from records
    group by batch_id
),

issue_types as (
    select batch_id, array_agg(distinct issue order by issue) as record_issue_types
    from records
    cross join lateral unnest(record_issues) as issue
    group by batch_id
),

loads as (
    select * from {{ source('audit', 'batch_loads') }}
)

select
    by_batch.batch_id,
    by_batch.reference_date,
    by_batch.load_id,
    by_batch.content_sha256,
    by_batch.bronze_row_count,
    by_batch.bronze_authorization_count,
    by_batch.bronze_requested_amount_cents,
    by_batch.invalid_record_count,
    by_batch.hours_present,
    loads.status as load_status,
    loads.declared_row_count,
    loads.declared_authorization_count,
    array(
        select hour
        from generate_series(0, 23) as hour
        where hour <> all(coalesce(by_batch.hours, '{}'))
        order by hour
    ) as missing_hours,
    array_remove(
        array[
            case when by_batch.load_count <> 1 or by_batch.content_count <> 1
                then 'mixed_loads' end,
            case when loads.load_id is null or loads.status <> 'loaded'
                then 'load_not_recorded' end,
            case when loads.content_sha256 is distinct from by_batch.content_sha256
                or loads.declared_row_count is distinct from by_batch.bronze_row_count
                or loads.declared_authorization_count is distinct from by_batch.bronze_authorization_count
                then 'manifest_mismatch' end
        ] || coalesce(issue_types.record_issue_types, '{}'),
        null
    ) as rejection_reasons
from by_batch
left join issue_types
    on issue_types.batch_id = by_batch.batch_id
left join loads
    on loads.load_id = by_batch.load_id
