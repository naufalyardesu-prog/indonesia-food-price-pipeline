-- Model staging dbt: membaca hasil loader, merapikan nama kolom.
-- Belum ada JOIN atau logika bisnis di sini.
select
    date_key,
    province_id,
    province_name,
    province_kode       as province_iso_code,
    latitude,
    longitude,
    price_level_id,
    commodity_id,
    price_idr,
    reference_price_min,
    reference_price_max,
    status_map,
    _loaded_at
from {{ source('staging', 'stg_daily_price') }}
