-- Fictional response codes and the status each one implies.
select
    response_code,
    response_description,
    expected_status as status
from {{ ref('response_codes') }}
