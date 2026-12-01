-- Grain: 1 baris = tanggal x provinsi x komoditas x level harga
-- Incremental: run berikutnya hanya memproses tanggal baru + 3 hari terakhir (lookback)
{{ config(
    materialized = 'incremental',
    unique_key = ['date_key', 'province_id', 'commodity_id', 'price_level_id'],
    incremental_strategy = 'delete+insert',
    indexes = [
        {'columns': ['date_key']},
        {'columns': ['commodity_id', 'province_id']}
    ]
) }}

select
    date_key,
    province_id,
    commodity_id,
    price_level_id,
    price_idr,
    _loaded_at
from {{ ref('stg_prices') }}
where price_idr is not null

{% if is_incremental() %}
  and date_key >= (select max(date_key) - 3 from {{ this }})
{% endif %}
