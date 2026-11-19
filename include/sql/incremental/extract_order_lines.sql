-- MySQL query, rendered by Jinja before it runs.
-- data_interval_start / data_interval_end come from the DAG run: for a @daily
-- run with logical date 2017-11-24 the window is [2017-11-24, 2017-11-25).
-- Filtering on the WINDOW (never on "now()") is what makes the task
-- reproducible: re-running 2017-11-24 next year returns exactly the same rows.
SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    DATE(o.order_purchase_timestamp) AS purchase_date,
    oi.order_item_id,
    oi.product_id,
    oi.seller_id,
    oi.price,
    oi.freight_value
FROM orders o
JOIN order_items oi ON oi.order_id = o.order_id
WHERE o.order_purchase_timestamp >= '{{ data_interval_start | ds }}'
  AND o.order_purchase_timestamp <  '{{ data_interval_end | ds }}'
