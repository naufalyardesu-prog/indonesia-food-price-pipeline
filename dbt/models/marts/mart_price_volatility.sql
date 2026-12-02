-- Pertanyaan: komoditas mana yang harganya paling naik-turun, dan kapan ada lonjakan?
-- Grain: tanggal x provinsi x komoditas x level (sama dengan fact).
-- Jendela memakai RANGE berbasis tanggal, jadi hari yang bolong tidak merusak hitungan.
with harga as (
    select
        f.date_key, f.province_id, f.commodity_id, f.price_level_id, f.price_idr,

        avg(f.price_idr) over w7  as ma_7,
        avg(f.price_idr) over w30 as ma_30,
        count(*)         over w30 as hari_dalam_30,
        stddev_samp(f.price_idr) over w30 as sd_30,
        avg(f.price_idr) over w7_sebelum as ma_7_sebelumnya
    from {{ ref('fact_daily_price') }} f
    window
        p  as (partition by f.province_id, f.commodity_id, f.price_level_id order by f.date_key),
        w7  as (p range between interval '6 days'  preceding and current row),
        w30 as (p range between interval '29 days' preceding and current row),
        w7_sebelum as (p range between interval '7 days' preceding and interval '1 day' preceding)
)
select
    h.date_key,
    h.province_id,
    prov.province_name,
    h.commodity_id,
    c.commodity_name,
    c.commodity_group,
    lvl.level_name,
    h.price_idr,
    round(h.ma_7, 0)  as ma_7,
    round(h.ma_30, 0) as ma_30,
    h.hari_dalam_30,
    round(100.0 * h.sd_30 / nullif(h.ma_30, 0), 1) as cv_30_pct,
    round(100.0 * (h.price_idr - h.ma_7_sebelumnya) / nullif(h.ma_7_sebelumnya, 0), 1)
                                                   as perubahan_vs_7hari_pct,
    coalesce(h.price_idr > 1.2 * h.ma_7_sebelumnya, false) as is_spike
from harga h
join {{ ref('dim_province') }}    prov on prov.province_id     = h.province_id
join {{ ref('dim_commodity') }}   c    on c.commodity_id       = h.commodity_id
join {{ ref('dim_price_level') }} lvl  on lvl.price_level_id   = h.price_level_id
