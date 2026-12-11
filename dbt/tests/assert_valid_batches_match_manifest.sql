-- A valid batch in Silver must match the manifest totals that the Bronze load
-- recorded in the audit. Returns the batches that do not.
with silver as (
    select batch_id, load_id, count(*) as row_count, sum(authorization_count) as authorization_count
    from {{ ref('authorizations') }}
    group by batch_id, load_id
)

select
    silver.batch_id,
    silver.row_count,
    loads.declared_row_count,
    silver.authorization_count,
    loads.declared_authorization_count
from silver
left join {{ source('audit', 'batch_loads') }} as loads
    on loads.load_id = silver.load_id
where loads.load_id is null
    or loads.status <> 'loaded'
    or loads.declared_row_count <> silver.row_count
    or loads.declared_authorization_count <> silver.authorization_count
