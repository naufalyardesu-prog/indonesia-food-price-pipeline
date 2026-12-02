select date_key, province_id, commodity_group
from {{ ref('mart_supply_chain_margin') }}
group by 1, 2, 3
having count(*) > 1
