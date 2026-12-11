{{ config(materialized='ephemeral') }}
-- Batches that may be published: valid in Silver, and whose latest quality
-- decision is accepted for the same load that Silver describes. Rejected
-- batches, batches waiting for review, and loads without a decision stay out,
-- so the previous published output remains available.
with latest_decisions as (
    select distinct on (batch_id)
        batch_id, load_id, outcome, checked_at, dag_id, dag_run_id, code_revision
    from {{ source('audit', 'batch_quality_results') }}
    order by batch_id, checked_at desc, result_id desc
)

select
    quality.batch_id,
    quality.reference_date,
    quality.load_id,
    quality.missing_hours,
    decisions.checked_at as accepted_at,
    decisions.dag_id as decision_dag_id,
    decisions.dag_run_id as decision_dag_run_id,
    decisions.code_revision as decision_code_revision
from {{ ref('batch_quality') }} as quality
inner join latest_decisions as decisions
    on decisions.batch_id = quality.batch_id
    and decisions.load_id = quality.load_id
where quality.quality_status = 'valid'
    and decisions.outcome = 'accepted'
