-- Pertanyaan: apakah harga di bawah, di dalam, atau di atas acuan pemerintah?
-- Acuan diambil dari versi yang berlaku PADA TANGGAL ITU (SCD Type 2).
select
    f.date_key,
    f.province_id,
    prov.province_name,
    f.commodity_id,
    c.commodity_name,
    f.price_level_id,
    lvl.level_name,
    f.price_idr,
    r.reference_price_min,
    r.reference_price_max,
    round(100.0 * (f.price_idr - r.reference_price_min) / r.reference_price_min, 1)
                                                as gap_vs_min_pct,
    case
        when f.price_idr < r.reference_price_min then 'di bawah acuan'
        when f.price_idr > r.reference_price_max then 'di atas acuan'
        else 'dalam rentang'
    end                                         as posisi_harga,
    s.status_map                                as status_api
from {{ ref('fact_daily_price') }} f
join {{ ref('ref_price_policy') }} r
  on  r.province_id    = f.province_id
  and r.commodity_id   = f.commodity_id
  and r.price_level_id = f.price_level_id
  and f.date_key between r.valid_from and r.valid_to
join {{ ref('dim_commodity') }}   c    on c.commodity_id     = f.commodity_id
join {{ ref('dim_province') }}    prov on prov.province_id   = f.province_id
join {{ ref('dim_price_level') }} lvl  on lvl.price_level_id = f.price_level_id
left join {{ ref('stg_prices') }} s
  on  s.date_key       = f.date_key
  and s.province_id    = f.province_id
  and s.commodity_id   = f.commodity_id
  and s.price_level_id = f.price_level_id
