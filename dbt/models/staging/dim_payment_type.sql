{#-
    One row per TLC payment type code, keyed by payment_type (docs/gold.md
    section 4).

    Built from the committed seed, so it needs no network. Code 0 is a Flex
    Fare trip and code 5 is "Unknown"; both keep their TLC names.
-#}

select
    payment_type,
    payment_type_name
from {{ ref('payment_type_lookup') }}
