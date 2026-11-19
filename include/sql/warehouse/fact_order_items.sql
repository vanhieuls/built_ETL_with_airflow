-- fact_order_items: one row per order line
DROP TABLE IF EXISTS {{ params.target_schema }}.fact_order_items__new;

CREATE TABLE {{ params.target_schema }}.fact_order_items__new AS
SELECT
    oi.order_id,
    oi.order_item_id,
    oi.product_id,
    oi.seller_id,
    o.customer_id,
    o.order_purchase_timestamp::date            AS purchase_date,
    oi.shipping_limit_date::date                AS shipping_limit_date,
    oi.price::numeric(14, 2)                    AS price,
    oi.freight_value::numeric(14, 2)            AS freight_value,
    (oi.price + oi.freight_value)::numeric(14, 2) AS total_item_value
FROM {{ params.source_schema }}.order_items oi
JOIN {{ params.source_schema }}.orders o ON o.order_id = oi.order_id;

ALTER TABLE {{ params.target_schema }}.fact_order_items__new ADD PRIMARY KEY (order_id, order_item_id);

DROP TABLE IF EXISTS {{ params.target_schema }}.fact_order_items CASCADE;
ALTER TABLE {{ params.target_schema }}.fact_order_items__new RENAME TO fact_order_items;
