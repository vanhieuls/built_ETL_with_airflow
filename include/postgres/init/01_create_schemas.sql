-- Runs ONLY the very first time the de_psql volume is created
-- (docker-entrypoint-initdb.d). The DAGs also run include/sql/setup/create_warehouse.sql
-- idempotently, so the warehouse self-heals even on an existing volume.
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS audit;
