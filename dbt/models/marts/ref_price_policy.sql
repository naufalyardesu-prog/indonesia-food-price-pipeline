-- SCD Type 2 yang diturunkan dari histori harian di staging.
-- Versi baru dimulai setiap kali nilai acuan berubah dibanding hari sebelumnya.
with harian as (
    select province_id, commodity_id, price_level_id, date_key,
           reference_price_min, reference_price_max
    from {{ ref('stg_prices') }}
    where reference_price_min is not null
),
tandai as (
    select *,
        case when reference_price_min is distinct from lag(reference_price_min) over w
               or reference_price_max is distinct from lag(reference_price_max) over w
             then 1 else 0 end as versi_baru
    from harian
    window w as (partition by province_id, commodity_id, price_level_id order by date_key)
),
bernomor as (
    select *,
        sum(versi_baru) over (partition by province_id, commodity_id, price_level_id
                              order by date_key) as version_no
    from tandai
),
versi as (
    select province_id, commodity_id, price_level_id, version_no,
           reference_price_min, reference_price_max,
           min(date_key) as valid_from
    from bernomor
    group by 1, 2, 3, 4, 5, 6
)
select *,
    coalesce(lead(valid_from) over (partition by province_id, commodity_id, price_level_id
                                    order by valid_from) - 1,
             date '9999-12-31') as valid_to,
    lead(valid_from) over (partition by province_id, commodity_id, price_level_id
                           order by valid_from) is null as is_current
from versi
