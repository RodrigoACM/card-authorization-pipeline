{{ config(tags=['gold']) }}
-- Every published day carries exactly the Silver totals of its batch: counts,
-- amounts by status, and the largest request.
select gold.batch_id
from {{ ref('fct_daily_authorizations') }} as gold
left join {{ ref('daily_summary') }} as silver
    on silver.batch_id = gold.batch_id
where silver.batch_id is null
    or gold.total_count <> silver.total_count
    or gold.approved_count <> silver.approved_count
    or gold.declined_count <> silver.declined_count
    or gold.timeout_count <> silver.timeout_count
    or gold.requested_amount_cents <> silver.requested_amount_cents
    or gold.authorized_amount_cents <> silver.authorized_amount_cents
    or gold.declined_amount_cents <> silver.declined_amount_cents
    or gold.max_requested_amount_cents <> silver.max_requested_amount_cents
    or gold.decline_rate is distinct from silver.decline_rate
