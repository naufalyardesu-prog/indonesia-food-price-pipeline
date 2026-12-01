-- Pertanyaan: berapa selisih harga produsen ke konsumen?
-- Hanya komoditas yang punya pasangan di seed (8 commodity_group).
with harga as (
    select
        f.date_key,
        f.province_id,
        c.commodity_group,
        c.price_level_id,
        f.price_idr
    from {{ ref('fact_daily_price') }} f
    join {{ ref('dim_commodity') }}   c on f.commodity_id = c.commodity_id
),
produsen as (select * from harga where price_level_id = 1),
konsumen as (select * from harga where price_level_id = 3)

select
    k.date_key,
    k.province_id,
    prov.province_name,
    k.commodity_group,
    p.price_idr                                   as producer_price,
    k.price_idr                                   as consumer_price,
    k.price_idr - p.price_idr                     as margin_idr,
    round(100.0 * (k.price_idr - p.price_idr) / p.price_idr, 1) as margin_pct
from konsumen k
join produsen p
  on  p.commodity_group = k.commodity_group
  and p.province_id     = k.province_id
  and p.date_key        = k.date_key
join {{ ref('dim_province') }} prov on prov.province_id = k.province_id
