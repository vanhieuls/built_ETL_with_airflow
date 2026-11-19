-- fact_orders: one row per order, enriched with payments + reviews + delivery KPIs
DROP TABLE IF EXISTS {{ params.target_schema }}.fact_orders__new;

CREATE TABLE {{ params.target_schema }}.fact_orders__new AS
WITH pay AS (
    SELECT order_id, SUM(payment_value) AS total_payment_value, COUNT(*) AS payment_count
    FROM {{ params.source_schema }}.payments
    GROUP BY order_id
),
rev AS (
    SELECT order_id, AVG(review_score)::numeric(4, 2) AS avg_review_score
    FROM {{ params.source_schema }}.order_reviews
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    COALESCE(o.order_status, 'unknown')                       AS order_status,
    o.order_purchase_timestamp::date                          AS purchase_date,
    COALESCE(o.order_approved_at, o.order_purchase_timestamp)::date AS approved_date,
    o.order_delivered_carrier_date::date                      AS delivered_carrier_date,
    o.order_delivered_customer_date::date                     AS delivered_customer_date,
    o.order_estimated_delivery_date::date                     AS estimated_delivery_date,
    (o.order_delivered_customer_date::date
        - o.order_estimated_delivery_date::date)              AS delivery_delay_days,
    COALESCE(o.order_delivered_customer_date::date
        > o.order_estimated_delivery_date::date, FALSE)       AS is_late_delivery,
    COALESCE(pay.total_payment_value, 0)::numeric(14, 2)      AS total_payment_value,
    COALESCE(pay.payment_count, 0)                            AS payment_count,
    rev.avg_review_score
FROM {{ params.source_schema }}.orders o
LEFT JOIN pay ON pay.order_id = o.order_id
LEFT JOIN rev ON rev.order_id = o.order_id;

ALTER TABLE {{ params.target_schema }}.fact_orders__new ADD PRIMARY KEY (order_id);
CREATE INDEX ON {{ params.target_schema }}.fact_orders__new (purchase_date);

DROP TABLE IF EXISTS {{ params.target_schema }}.fact_orders CASCADE;
ALTER TABLE {{ params.target_schema }}.fact_orders__new RENAME TO fact_orders;
