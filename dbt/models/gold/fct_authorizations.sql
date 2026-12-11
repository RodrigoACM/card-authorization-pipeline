-- Published authorization groups at the date x hour x brand x card variant x
-- response code grain. Only accepted batches appear, each with the load that
-- Silver describes. Counts by status make weighted rates easy to aggregate:
-- sum the counts first, then divide.
with authorizations as (
    select * from {{ ref('authorizations') }}
),

published as (
    select batch_id, load_id from {{ ref('published_batches') }}
)

select
    authorizations.reference_date,
    authorizations.hour::smallint as hour,
    authorizations.hour_start,
    authorizations.brand,
    authorizations.card_variant,
    authorizations.response_code,
    authorizations.status,
    authorizations.authorization_count,
    case when authorizations.status = 'approved' then authorizations.authorization_count else 0 end
        as approved_count,
    case when authorizations.status = 'declined' then authorizations.authorization_count else 0 end
        as declined_count,
    case when authorizations.status = 'timeout' then authorizations.authorization_count else 0 end
        as timeout_count,
    authorizations.requested_amount_cents,
    authorizations.authorized_amount_cents,
    authorizations.declined_amount_cents,
    authorizations.timeout_amount_cents,
    authorizations.max_requested_amount_cents,
    authorizations.batch_id,
    authorizations.load_id
from authorizations
inner join published
    on published.batch_id = authorizations.batch_id
    and published.load_id = authorizations.load_id
