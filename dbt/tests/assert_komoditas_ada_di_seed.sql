-- Setiap komoditas di staging wajib terdaftar di seed (punya commodity_group).
-- Gagal jika API menambah komoditas baru yang belum dimapping.
select distinct s.commodity_id
from {{ ref('stg_prices') }} s
left join {{ ref('seed_commodity') }} c on c.commodity_id = s.commodity_id
where c.commodity_id is null
