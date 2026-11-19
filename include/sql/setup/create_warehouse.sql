-- =============================================================================
-- Idempotent warehouse bootstrap. Every statement is IF NOT EXISTS, so this
-- file can run before every load without side effects.
-- Executed by WarehouseHook.ensure_schemas().
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS audit;

-- One row per load performed by MySqlToPostgresOperator / file ingestion.
CREATE TABLE IF NOT EXISTS audit.load_history (
    id            BIGSERIAL PRIMARY KEY,
    dag_id        TEXT        NOT NULL,
    run_id        TEXT        NOT NULL,
    task_id       TEXT        NOT NULL,
    target_table  TEXT        NOT NULL,
    load_mode     TEXT        NOT NULL,
    rows_loaded   BIGINT      NOT NULL,
    extra         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per data-quality check evaluated by 05_data_quality.
CREATE TABLE IF NOT EXISTS audit.data_quality_results (
    id          BIGSERIAL PRIMARY KEY,
    dag_id      TEXT        NOT NULL,
    run_id      TEXT        NOT NULL,
    check_name  TEXT        NOT NULL,
    passed      BOOLEAN     NOT NULL,
    observed    TEXT,
    threshold   TEXT,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per (correlation id, 05 run): the FINAL status of a data-quality
-- run, written even when the hard gates fail. 09_master_orchestrator waits
-- for its own correlation id here.
CREATE TABLE IF NOT EXISTS audit.dq_runs (
    id             BIGSERIAL PRIMARY KEY,
    correlation_id TEXT        NOT NULL,
    dq_dag_run_id  TEXT        NOT NULL,
    status         TEXT        NOT NULL,  -- success | failed
    finished_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS dq_runs_correlation_idx ON audit.dq_runs (correlation_id);

-- Alerts written by elt_toolkit.notifiers.PipelineAlertNotifier.
CREATE TABLE IF NOT EXISTS audit.alerts (
    id         BIGSERIAL PRIMARY KEY,
    dag_id     TEXT,
    run_id     TEXT,
    task_id    TEXT,
    severity   TEXT,
    message    TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Incremental target maintained by 03_incremental_orders (UPSERT by day).
CREATE TABLE IF NOT EXISTS warehouse.daily_sales (
    sales_date        DATE PRIMARY KEY,
    orders_count      INTEGER        NOT NULL,
    items_count       INTEGER        NOT NULL,
    gross_revenue     NUMERIC(14, 2) NOT NULL,
    freight_revenue   NUMERIC(14, 2) NOT NULL,
    avg_order_value   NUMERIC(14, 2),
    source_run_id     TEXT           NOT NULL,
    updated_at        TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- Partner files ingested by 06_file_ingestion (idempotent per source_file).
CREATE TABLE IF NOT EXISTS staging.landing_reviews (
    review_id     TEXT,
    order_id      TEXT,
    review_score  INTEGER,
    review_comment TEXT,
    review_date   DATE,
    source_file   TEXT        NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Output of 07_dynamic_mapping (one row per state per run date).
CREATE TABLE IF NOT EXISTS warehouse.state_sales_report (
    report_date    DATE    NOT NULL,
    customer_state TEXT    NOT NULL,
    orders_count   INTEGER NOT NULL,
    revenue        NUMERIC(14, 2) NOT NULL,
    avg_review     NUMERIC(4, 2),
    late_ratio     NUMERIC(6, 4),
    PRIMARY KEY (report_date, customer_state)
);
