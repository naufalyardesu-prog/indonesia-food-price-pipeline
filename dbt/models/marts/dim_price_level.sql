-- Hanya 2 baris dan tidak akan berubah, jadi ditulis langsung.
-- Level 2 (grosir) sengaja tidak ada karena dikeluarkan dari pipeline.
select *
from (values
    (1, 'Produsen', 'Harga di tingkat petani, peternak, atau penggilingan'),
    (3, 'Konsumen', 'Harga eceran di pasar')
) as t(price_level_id, level_name, description)
