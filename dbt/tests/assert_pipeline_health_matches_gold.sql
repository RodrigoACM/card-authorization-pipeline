{{ config(severity='warn', tags=['gold', 'health']) }}
-- The pipeline-health view agrees with Gold and Silver: every published day
-- is marked published, every loaded day appears, and every batch with
-- quarantined records shows up in the quarantine view.
select 'published day not marked published' as problem, daily.reference_date::text as detail
from {{ ref('fct_daily_authorizations') }} as daily
left join {{ ref('rpt_pipeline_days') }} as health
    on health.calendar_date = daily.reference_date
where health.is_published is distinct from true

union all

select 'loaded day missing from health view', loads.reference_date::text
from {{ source('audit', 'batch_loads') }} as loads
left join {{ ref('rpt_pipeline_days') }} as health
    on health.calendar_date = loads.reference_date
where loads.reference_date is not null and health.calendar_date is null

union all

select 'quarantined batch missing from quarantine view', quality.batch_id
from {{ ref('batch_quality') }} as quality
where quality.quarantined_row_count > 0
    and not exists (
        select 1 from {{ ref('rpt_pipeline_quarantine') }} as quarantine
        where quarantine.batch_id = quality.batch_id
    )
