-- Dibuat dengan SQL: satu baris per tanggal, dari tanggal data paling awal sampai paling akhir.
with batas as (
    select min(date_key) as awal, max(date_key) as akhir
    from {{ ref('stg_prices') }}
),
tanggal as (
    select generate_series(awal, akhir, interval '1 day')::date as date_key
    from batas
)
select
    date_key,
    extract(isodow from date_key)::int as day_of_week,
    (array['Senin','Selasa','Rabu','Kamis','Jumat','Sabtu','Minggu'])
        [extract(isodow from date_key)::int] as day_name,
    extract(week  from date_key)::int as week_of_year,
    extract(month from date_key)::int as month,
    (array['Januari','Februari','Maret','April','Mei','Juni','Juli',
           'Agustus','September','Oktober','November','Desember'])
        [extract(month from date_key)::int] as month_name,
    extract(year  from date_key)::int as year,
    extract(isodow from date_key) in (6, 7) as is_weekend
from tanggal
