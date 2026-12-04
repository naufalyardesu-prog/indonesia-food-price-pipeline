# Indonesia Food Price Pipeline

Pipeline data **batch harian** yang mengambil harga pangan per provinsi dari Panel Harga
Badan Pangan Nasional, menyimpannya sebagai data lake berlapis (bronze → silver), memuatnya
ke warehouse PostgreSQL, lalu memodelkannya dengan **dbt** menjadi star schema dan data mart
untuk menjawab pertanyaan rantai pasok pangan.

> Final project Data Engineering · Yardan Naufal Mubarak

![Dashboard Metabase](docs/img/dashboard.png)

**Data saat ini:** 116 hari (1 Agustus – 24 November 2026) · 38 provinsi · 41 komoditas ·
**129.970 baris** di fact · `dbt build`: 36 lulus, 1 warning.

---

## Pertanyaan bisnis

| Pertanyaan | Dijawab oleh |
|---|---|
| Berapa selisih harga dari produsen ke konsumen, per komoditas dan provinsi? | `mart_supply_chain_margin` |
| Di mana harga berada di bawah (merugikan petani) atau di atas (membebani pembeli) acuan pemerintah? | `mart_price_vs_policy` |
| Komoditas mana yang harganya paling tidak stabil, dan kapan terjadi lonjakan? | `mart_price_volatility` |

**Temuan (1 Agustus – 24 November 2026):**

- Rata-rata margin produsen → konsumen: **cabai merah besar 64,4%**, bawang merah 50,9%, cabai rawit 49,1%, sedangkan **beras medium hanya 1,2%** dan beras premium 6,3%.
- Harga **cabai rawit merah** di konsumen naik dari ± Rp57 rb/kg (Agustus) ke ± Rp101 rb/kg (pertengahan Oktober), **± +75%**.
- Pada 24 November, harga **beras SPHP** di konsumen berada **di bawah acuan di 34 dari 37 provinsi**, sedangkan cabai, gula, dan Minyakita mayoritas di atas acuan.
- Arti status Panel Harga **berlawanan per level**: di produsen, *Intervensi* muncul saat harga **di bawah** acuan; di konsumen, saat harga **di atas** acuan.
- Acuan harga beras **berbeda antar wilayah** (3 nilai), sehingga perbandingan harga vs acuan harus per provinsi.
- Ada **1.621 baris margin negatif** (harga produsen > harga konsumen), terutama beras medium. Terdeteksi otomatis oleh dbt test sebagai warning.

---

## Arsitektur

```mermaid
flowchart LR
    API[Panel Harga API<br/>41 request/hari] -->|extract<br/>Python + retry| B[(Bronze<br/>JSON per tanggal)]
    B -->|transform<br/>PySpark| S[(Silver<br/>Parquet per tanggal)]
    S -->|load<br/>delete-insert| ST[(Staging<br/>Postgres, partisi bulan)]
    ST -->|dbt build| G[(Gold<br/>star schema + mart)]
    G --> M[Metabase]
    AF{{Airflow DAG harian 06.00 WIB}} -.-> B & S & ST & G
```

Semua berjalan di **Docker Compose** pada satu laptop (RAM 8 GB): Airflow (LocalExecutor),
Postgres metadata, Postgres warehouse, dan Metabase (hanya saat demo).

DAG `food_price_daily`:

```
extract_prices ─► transform_silver ─► load_staging ─► dbt_build
```

| Task | Yang dilakukan |
|---|---|
| `extract_prices` | 41 request (14 komoditas produsen + 27 konsumen), jeda 3 detik, retry dengan exponential backoff, resume jika gagal di tengah |
| `transform_silver` | Spark dengan schema eksplisit: flatten JSON, parsing tipe, pembersihan, tulis Parquet |
| `load_staging` | Delete-insert per tanggal dalam satu transaksi (idempoten) ke tabel yang dipartisi per bulan |
| `dbt_build` | Seed, model, dan 26 test data quality |

---

## Tech stack dan alasannya

| Lapisan | Tool | Kenapa |
|---|---|---|
| Orkestrasi | Apache Airflow 2.10 | Retry, urutan task, backfill per tanggal, riwayat run |
| Extract | Python `requests` + `tenacity` | API tidak terdokumentasi dan sering timeout; butuh retry dan jeda |
| Transform | PySpark (local mode) | Schema eksplisit menangkap perubahan format API; tulis Parquet per partisi |
| Data lake | JSON (bronze), Parquet (silver) | Bronze menyimpan bukti asli; Parquet menyimpan tipe data dan terkompresi |
| Warehouse | PostgreSQL 16 | Volume puluhan ribu baris; gratis dan reproducible; mendukung partitioning dan index |
| Modeling | dbt-core 1.12 | Lineage otomatis, test, incremental build, dokumentasi |
| BI | Metabase (LTS) | Dashboard open source; dijalankan hanya saat demo untuk menghemat RAM |
| Infrastruktur | Docker Compose | Seluruh platform jalan dengan satu perintah |

Trade-off yang disadari: Spark lebih berat dari yang dibutuhkan volume saat ini; Postgres
berbasis baris, sehingga untuk ratusan juta baris warehouse kolumnar lebih tepat.

---

## Data model

**Grain fact:** 1 baris = tanggal × provinsi × komoditas × level harga.

| Tabel | Isi | Strategi |
|---|---|---|
| `fact_daily_price` | Harga harian | Incremental, delete+insert, lookback 3 hari untuk menangkap data yang terlambat masuk (mis. run gagal yang dijalankan ulang) |
| `dim_province` | Nama, kode ISO 3166-2, koordinat | Full refresh (SCD Type 1) |
| `dim_commodity` | Nama, satuan, **`commodity_group`** | Dari seed CSV (SCD Type 1) |
| `dim_date` | Hari, minggu, bulan, akhir pekan | Dibuat dengan `generate_series` |
| `dim_price_level` | Produsen, konsumen | Statis |
| `ref_price_policy` | HPP/HAP per provinsi × komoditas × level, `valid_from`/`valid_to` | **SCD Type 2** yang diturunkan dari histori harian di staging |

**`commodity_group`** adalah *conformed dimension*: API memberi ID berbeda untuk barang yang
sama di tiap level, jadi pasangan produsen–konsumen dipetakan manual di seed. 5 pasangan
cocok dari nama, 3 ditambahkan manual (beras medium, beras premium, gula). Sapi hidup vs
daging, gabah vs beras, dan kedelai lokal vs impor **sengaja tidak** dipasangkan.

---

## Data quality

**Saat transform (Spark):**

- `status_map` berisi angka 1–38 pada baris yang tidak punya harga acuan (contoh satu tanggal: 444 baris) → diubah menjadi NULL. Setelahnya, baris dengan acuan = baris dengan status valid (679 = 679).
- Harga acuan berbentuk teks rentang `"25.000 - 30.000"` → dipecah menjadi dua kolom angka.
- Harga 0 → NULL sebagai pengaman (dicek: tidak ditemukan di data aktual).

**Saat modeling (dbt, 26 test):**

- `unique`, `not_null`, `relationships` (setiap key fact ada di dimensinya), `accepted_values`
- Grain fact dan mart unik, rumus margin benar, harga produsen positif
- Setiap komoditas di staging wajib terdaftar di seed (menangkap komoditas baru dari API)
- Margin negatif sebagai **warning**, bukan error

**Idempotensi:** setiap lapisan diproses per tanggal. Tanggal yang diproses ulang tidak menghasilkan duplikat.

---

## Menjalankan

Prasyarat: Docker Desktop (WSL2), RAM ≥ 8 GB.

```bash
git clone https://github.com/naufalyardesu-prog/indonesia-food-price-pipeline.git
cd indonesia-food-price-pipeline
cp .env.example .env            # isi password
docker compose up -d            # Airflow + Postgres
# Airflow UI: http://localhost:8080

# satu tanggal (data D → logical date D+1)
docker compose exec airflow-scheduler airflow dags test food_price_daily 2026-11-25T00:00:00+00:00

# backfill rentang tanggal
docker compose exec -d airflow-scheduler airflow dags backfill food_price_daily -s 2026-07-31 -e 2026-09-30

# dashboard
docker compose --profile demo up -d metabase   # http://localhost:3000
```

| Layanan | Alamat dari laptop |
|---|---|
| Airflow UI | http://localhost:8080 |
| Postgres warehouse | `localhost:5434` |
| Postgres metadata Airflow | `localhost:5433` |
| Metabase (profile `demo`) | http://localhost:3000 |

---

## Struktur repo

```
dags/                 DAG Airflow
src/extract/          Klien API Panel Harga
src/transform/        Job Spark bronze → silver
src/load/             Loader silver → staging
dbt/                  Proyek dbt (seed, model, test)
sql/warehouse_init/   Inisialisasi schema warehouse
docs/                 Desain, sampel API, konteks proyek
```

---

## Keterbatasan dan rencana

- API tidak resmi dan dapat berubah tanpa pemberitahuan; perubahan format akan tertangkap oleh schema Spark dan dbt test.
- Data produsen hanya mencakup 2–23 provinsi per komoditas, sehingga analisis margin terbatas pada provinsi tersebut.
- Seluruh platform berjalan di satu mesin.
- Rencana: unit test pytest + GitHub Actions, dokumentasi dbt (`dbt docs`), alert lonjakan harga.
