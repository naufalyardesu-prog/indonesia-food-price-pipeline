-- Sumber: seed (nama, satuan, dan commodity_group hasil keputusan manual)
select
    commodity_id,
    commodity_name,
    price_level_id,
    unit,
    commodity_group
from {{ ref('seed_commodity') }}
