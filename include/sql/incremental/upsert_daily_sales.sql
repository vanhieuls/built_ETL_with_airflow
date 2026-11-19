-- UPSERT pattern (INSERT ... ON CONFLICT DO UPDATE): idempotent by primary key.
-- Re-running a day overwrites that day's row instead of duplicating it.
INSERT INTO warehouse.daily_sales AS t (
    sales_date, orders_count, items_count, gross_revenue, freight_revenue,
    avg_order_value, source_run_id, updated_at
)
SELECT
    purchase_date::date                                   AS sales_date,
    COUNT(DISTINCT order_id)                              AS orders_count,
    COUNT(*)                                              AS items_count,
    ROUND(SUM(price)::numeric, 2)                         AS gross_revenue,
    ROUND(SUM(freight_value)::numeric, 2)                 AS freight_revenue,
    ROUND((SUM(price + freight_value) / NULLIF(COUNT(DISTINCT order_id), 0))::numeric, 2) AS avg_order_value,
    '{{ run_id }}'                                        AS source_run_id,
    now()                                                 AS updated_at
FROM staging.order_lines_incremental
WHERE purchase_date >= '{{ data_interval_start | ds }}'
  AND purchase_date <  '{{ data_interval_end | ds }}'
GROUP BY purchase_date::date
ON CONFLICT (sales_date) DO UPDATE SET
    orders_count    = EXCLUDED.orders_count,
    items_count     = EXCLUDED.items_count,
    gross_revenue   = EXCLUDED.gross_revenue,
    freight_revenue = EXCLUDED.freight_revenue,
    avg_order_value = EXCLUDED.avg_order_value,
    source_run_id   = EXCLUDED.source_run_id,
    updated_at      = now();
