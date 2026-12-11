-- Every Bronze record ends up in exactly one place: Silver or quarantine.
-- Returns the batches where the rows or authorizations do not add up.
with bronze as (
    select batch_id, count(*) as row_count, sum(authorization_count) as authorization_count
    from {{ source('bronze', 'authorization_records') }}
    group by batch_id
),

downstream as (
    select batch_id, record_number, authorization_count from {{ ref('authorizations') }}
    union all
    select batch_id, record_number, authorization_count from {{ ref('authorization_quarantine') }}
),

downstream_totals as (
    select batch_id, count(*) as row_count, sum(authorization_count) as authorization_count
    from downstream
    group by batch_id
)

select
    coalesce(bronze.batch_id, downstream_totals.batch_id) as batch_id,
    bronze.row_count as bronze_rows,
    downstream_totals.row_count as downstream_rows,
    bronze.authorization_count as bronze_authorizations,
    downstream_totals.authorization_count as downstream_authorizations
from bronze
full outer join downstream_totals
    on downstream_totals.batch_id = bronze.batch_id
where bronze.row_count is distinct from downstream_totals.row_count
    or bronze.authorization_count is distinct from downstream_totals.authorization_count
