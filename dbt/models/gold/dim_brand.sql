-- Fictional card brands. Reports show both together and break them down.
select brand, brand_rank
from {{ ref('card_brands') }}
