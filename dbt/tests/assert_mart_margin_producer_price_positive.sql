select date_key, province_id, commodity_group, producer_price
from {{ ref('mart_supply_chain_margin') }}
where producer_price is null
   or producer_price <= 0
