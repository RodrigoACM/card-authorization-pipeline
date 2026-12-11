{{ config(tags=['gold']) }}
-- Gold holds only loads whose latest quality decision is accepted.
with latest_decisions as (
    select distinct on (batch_id) batch_id, load_id, outcome
    from {{ source('audit', 'batch_quality_results') }}
    order by batch_id, checked_at desc, result_id desc
)

select facts.batch_id, facts.load_id, decisions.outcome, decisions.load_id as decided_load_id
from (select distinct batch_id, load_id from {{ ref('fct_authorizations') }}) as facts
left join latest_decisions as decisions
    on decisions.batch_id = facts.batch_id
where decisions.outcome is distinct from 'accepted'
    or decisions.load_id <> facts.load_id
