-- Card variants offered by both brands, with the short report label.
select card_variant, card_variant_label, variant_rank
from {{ ref('card_variants') }}
