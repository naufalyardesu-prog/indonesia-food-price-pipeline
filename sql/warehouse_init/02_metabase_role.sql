-- User read-only untuk Metabase: hanya boleh membaca schema gold.
-- Dijalankan otomatis saat container warehouse pertama kali dibuat.
CREATE ROLE metabase_ro LOGIN PASSWORD 'metabase_ro';
GRANT CONNECT ON DATABASE food_price TO metabase_ro;
GRANT USAGE ON SCHEMA gold TO metabase_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO metabase_ro;
-- Tabel yang dibuat ulang dbt setiap hari otomatis bisa dibaca juga
ALTER DEFAULT PRIVILEGES FOR ROLE warehouse IN SCHEMA gold GRANT SELECT ON TABLES TO metabase_ro;
