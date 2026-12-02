select date_key, province_id, commodity_id, price_level_id
from {{ ref('fact_daily_price') }}
group by 1, 2, 3, 4
having count(*) > 1
