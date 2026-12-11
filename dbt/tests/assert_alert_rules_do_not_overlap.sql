-- Two versions of the same rule never apply on the same day, so each
-- reference date has exactly one threshold.
select earlier.rule_version, later.rule_version as overlapping_version
from {{ ref('alert_rules') }} as earlier
inner join {{ ref('alert_rules') }} as later
    on later.metric = earlier.metric
    and later.rule_version <> earlier.rule_version
    and later.effective_from >= earlier.effective_from
    and (earlier.effective_to is null or later.effective_from <= earlier.effective_to)
