select date_key, province_id, commodity_group
from {{ ref('mart_supply_chain_margin') }}
where margin_idr is distinct from (consumer_price - producer_price)
   or margin_pct is distinct from round(
       100.0 * (consumer_price - producer_price)
       / nullif(producer_price, 0),
       1
   )
