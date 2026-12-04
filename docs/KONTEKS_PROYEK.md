# Konteks Proyek: Indonesia Food Price Pipeline

> Dokumen ini merangkum status, keputusan desain, dan temuan data proyek.
> Untuk melanjutkan di sesi/percakapan baru: baca file ini dulu.

Pemilik: Yardan Naufal Mubarak · Final project Data Engineering (Dibimbing)
Repo: github.com/naufalyardesu-prog/indonesia-food-price-pipeline

---

## 1. Ringkasan

Pipeline **batch harian** yang menarik harga pangan per provinsi dari API Panel Harga
Badan Pangan Nasional (tidak terdokumentasi, ditemukan lewat DevTools), lalu menyusunnya
menjadi star schema untuk analisis margin rantai pasok dan perbandingan harga vs HPP/HAP.

- Sumber: `https://api-panelhargav2.badanpangan.go.id/api/front`
- Level harga dipakai: **1 = produsen (14 komoditas)**, **3 = konsumen (27 komoditas)** → **41 request/hari**
- Level 2 (grosir) dikeluarkan: datanya sering kosong di banyak hari.
- Semua lokal (tanpa Google Cloud), laptop RAM 8 GB, WSL2 dibatasi 5 GB.

## 2. Arsitektur

```
API ─► bronze (JSON) ─► silver (Parquet) ─► staging (Postgres) ─► gold (dbt) ─► Metabase
       data lake         data lake            warehouse            warehouse
```

| Komponen | Detail |
|---|---|
| Orkestrasi | Airflow 2.10.5, LocalExecutor, Docker Compose |
| Extract | Python requests + tenacity (retry backoff, timeout (10,60), jeda 3 dtk, resume skip file) |
| Transform | PySpark local[2], driver 1g, schema eksplisit |
| Data lake | `data/bronze/date=YYYY-MM-DD/`, `data/silver/daily_price/date=YYYY-MM-DD/` |
| Warehouse | Postgres 16 container `warehouse`, port host **5434**, db `food_price`, schema `staging` & `gold` |
| Metadata Airflow | Postgres terpisah, port host 5433 |
| Modeling | dbt-core 1.12.7 + dbt-postgres 1.11.0 (paket `dbt-state` dihapus: minta login cloud) |

DAG `food_price_daily`: jadwal **06.00 WIB**, mengambil data **H-1** (data hari itu baru final
pukul 11.00 WIB, sesuai kolom `keterangan` API). Tanggal dihitung dari `data_interval_start`
dikonversi ke Asia/Jakarta (Airflow memakai UTC). Task: `extract_prices` → `transform_silver`
→ `load_staging` → `dbt_build` (BashOperator, `dbt build --target-path /tmp/dbt_target --log-path /tmp/dbt_logs`).

## 3. Status (per 3 Des 2026)

| Bagian | Status |
|---|---|
| Extract, transform, load staging, DAG harian | ✅ |
| Backfill 1 Agt – 24 Nov 2026 | ✅ 116 hari, 129.970 baris, 4 partisi bulan |
| dbt: seed, stg_prices, 4 dim, fact incremental | ✅ |
| dbt: ref_price_policy (SCD2), mart_supply_chain_margin, mart_price_vs_policy, mart_price_volatility | ✅ |
| dbt test: 26 test (generic + singular, 4 ditulis sendiri) | ✅ |
| `dbt build --full-refresh` setelah backfill | ✅ PASS=36 WARN=1 (1.621 margin negatif), 7,26 detik; fact = staging = 129.970 |
| dbt di Docker (venv `/home/airflow/dbt_venv`, `requirements-dbt.txt`) + task `dbt_build` | ✅ uji end-to-end data 24 Nov: ± 6 menit |
| Variabel DBT_HOST/DBT_PORT/DBT_PROFILES_DIR dipindah ke `environment:` docker-compose | ✅ commit 23b2709 |
| Metabase v0.64.10 (profile `demo`, user read-only `metabase_ro`) + 3 chart | ✅ |
| README + screenshot dashboard di repo | ⏳ |
| Uji mesin bersih (clone baru → `docker compose up`) | ⏳ |
| pytest + GitHub Actions | rencana pengembangan |

Partisi staging: Agt 31 hari / 34.824 baris · Sep 30 / 33.572 · Okt 31 / 34.725 · Nov 24 / 26.849.

Angka uji end-to-end (data 24 Nov): extract 41/41 berhasil (± 5 menit, bottleneck = jeda API),
silver & staging 1.129 baris, dbt_build ± 3 detik: fact incremental 5.590 baris (20–24 Nov),
mart margin 5.826, mart price_vs_policy 37.311, margin negatif 790 (warning).

## 4. Lapisan dan teknik load

| Lapisan | Partisi | Teknik | Alasan |
|---|---|---|---|
| Bronze | folder per hari | append-only, skip file yang ada | bukti asli API, bisa resume |
| Silver | folder per hari | overwrite per partisi | idempoten |
| Staging | tabel per **bulan** | delete-insert per tanggal, 1 transaksi | idempoten; partisi Postgres = tabel fisik, per hari terlalu banyak tabel |
| fact | — (index date_key; commodity+province) | dbt incremental, delete+insert, **lookback 3 hari** | hemat, tangkap data yang terlambat masuk (run gagal yang diulang); revisi API pada tanggal lama tidak tertangkap karena bronze melewati file yang sudah ada |
| dim | — | table (full refresh), SCD Type 1 | kecil |
| ref_price_policy | — | table, **SCD Type 2 diturunkan dari histori staging** | API mengirim acuan harian → riwayat bisa dibangun ulang (lebih baik dari dbt snapshot) |
| mart | — | table | dibangun ulang dari fact + dim |

## 5. Model gold (dbt, schema `gold`)

| Model | Isi / grain |
|---|---|
| seed_commodity | commodity_id, nama, level, unit (kg/liter), **commodity_group** (41 baris) |
| stg_prices (view) | rename kolom dari staging (`province_kode` → `province_iso_code`) |
| dim_commodity | dari seed (41 baris) |
| dim_province | DISTINCT ON province_id, nilai terbaru (38 baris) |
| dim_date | generate_series, nama hari/bulan Indonesia, is_weekend |
| dim_price_level | VALUES (1 Produsen, 3 Konsumen) |
| fact_daily_price | tanggal × provinsi × komoditas × level, price_idr (129.970 baris) |
| ref_price_policy | provinsi × komoditas × level × versi, valid_from/valid_to/is_current |
| mart_supply_chain_margin | konsumen − produsen per commodity_group, provinsi, tanggal |
| mart_price_vs_policy | harga vs acuan berlaku (join SCD2), posisi_harga + status_api |
| mart_price_volatility | ma_7, ma_30 (RANGE per tanggal), cv_30_pct, is_spike (>20% di atas rata-rata 7 hari sebelumnya) |

**commodity_group**: 8 pasangan produsen–konsumen. 5 cocok otomatis dari nama (bawang merah,
cabai merah besar, cabai merah keriting, cabai rawit merah, telur ayam ras) + 3 manual
(beras medium [5↔28], beras premium [6↔27], gula konsumsi [148↔37]). Sengaja **tidak**
dipasangkan: sapi hidup vs daging sapi, ayam hidup vs daging ayam, gabah (GKP/GKG) vs beras,
kedelai lokal vs impor, jagung pipilan vs jagung tk peternak.

## 6. Temuan data (bukti)

- `status_map` berisi angka 1–38 di 444 baris = persis baris tanpa HPP/HAP → di-NULL-kan.
  Setelah cleaning: baris dengan acuan (679/hari) = baris dengan status valid (679).
- `hpp_hap` berupa teks rentang "25.000 - 30.000" → `reference_price_min/max`.
- `province_kode` adalah kode **ISO 3166-2** (contoh `ID-YO`), bukan kode BPS.
- **Harga 0 tidak ada** (0 dari 60.445 baris): provinsi yang tidak lapor tidak dikirim API.
  Aturan 0 → NULL dipertahankan sebagai pengaman.
- Cakupan produsen hanya 2–23 provinsi per komoditas; konsumen 36–38.
- Acuan HPP/HAP **berbeda per provinsi** untuk beras medium/premium/SPHP (3 nilai),
  bawang putih & gula (2 nilai) → grain ref memakai provinsi.
- Tidak ada perubahan aturan acuan selama Okt–Nov (semua versi 1).
- Arti status per level: **produsen** Intervensi = harga **di bawah** acuan;
  **konsumen** Intervensi = harga **di atas** acuan. Ambang Aman/Waspada/Intervensi di
  konsumen tumpang tindih (bukan satu ambang %), jadi mart menyimpan `posisi_harga`
  (aturan sendiri, transparan) dan `status_api` (pembanding).
- Rata-rata margin 1 Agt – 24 Nov: cabai merah besar 64,4% (12 provinsi), bawang merah 50,9%,
  cabai rawit merah 49,1%, cabai merah keriting 48,6%, gula 12,6% (4 provinsi), telur 12,2%,
  beras premium 6,3%, beras medium 1,2%.
- Cabai rawit merah (konsumen): ± Rp57 rb (Agt) → ± Rp101 rb (pertengahan Okt, ± +75%) → ± Rp93 rb (Nov).
- 24 Nov (konsumen): beras SPHP di bawah acuan di 34 dari 37 provinsi; cabai, gula, Minyakita,
  beras premium mayoritas di atas acuan.
- Margin negatif: 1.621 baris (dbt test warning). Sampel 23 Nov: 90% beras medium, harga
  penggilingan > harga eceran. Dugaan: harga eceran beras tertahan acuan/program SPHP, atau
  kualitas tidak sepenuhnya setara. Pasangan dipertahankan; dicatat sebagai temuan; dbt test warning.
- Bottleneck pipeline ada di extract (jeda sopan ke API), bukan transformasi (dbt ± 3 detik).
- Rentang tanggal API mengembalikan rata-rata, bukan harian → 1 request per tanggal.

## 7. Cara menjalankan

```bash
cd ~/projects/indonesia-food-price-pipeline
docker compose up -d                       # Airflow + 2 Postgres
# backfill
docker compose exec -d airflow-scheduler airflow dags backfill food_price_daily -s <tgl> -e <tgl>
# tes satu tanggal data D: logical date = D+1
docker compose exec airflow-scheduler airflow dags test food_price_daily <D+1>T00:00:00+00:00

# dbt (development, di WSL)
source .venv/bin/activate
cd dbt
export DBT_PASSWORD=<password_warehouse>   # ketik per baris, jangan digabung
export DBT_PROFILES_DIR=.
dbt seed && dbt run && dbt test

# query warehouse
docker compose exec warehouse psql -U warehouse -d food_price -P pager=off -c "SELECT ..."
```

## 8. Langkah berikutnya

Presentasi final: **Minggu, 6 Desember 2026**.

1. README + screenshot dashboard (`docs/img/dashboard.png`) di-commit.
2. Uji mesin bersih: clone ke folder baru → `cp .env.example .env` → `docker compose up -d`.
3. Slide final dari template Dibimbing (Introduction, Overview Project, Main Project).
4. Logbook.
5. Pengembangan setelah presentasi: pytest + GitHub Actions, `dbt docs`, alert lonjakan harga,
   `procps` di Dockerfile (hilangkan log `ps: command not found` dari Spark).

Cara menjalankan Metabase: `docker compose --profile demo up -d metabase` → http://localhost:3000,
koneksi host `warehouse`, port 5432, db `food_price`, user `metabase_ro`.
