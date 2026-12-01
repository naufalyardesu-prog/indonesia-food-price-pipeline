-- Sumber: stg_prices. Satu baris per provinsi.
-- DISTINCT ON + ORDER BY date_key DESC = ambil nilai TERBARU (SCD Type 1).
select distinct on (province_id)
    province_id,
    province_name,
    province_iso_code,
    latitude,
    longitude
from {{ ref('stg_prices') }}
order by province_id, date_key desc
