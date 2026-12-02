-- Margin negatif (harga konsumen < produsen) tidak menghentikan pipeline,
-- hanya dicatat sebagai PERINGATAN untuk diperiksa.
{{ config(severity = 'warn') }}
select *
from {{ ref('mart_supply_chain_margin') }}
where margin_pct < 0
