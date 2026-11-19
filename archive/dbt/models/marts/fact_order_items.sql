{{ config(materialized='table') }}

SELECT
    oi.order_id,
    oi.order_item_id,
    oi.product_id,
    oi.seller_id,
    oi.shipping_limit_date,
    oi.price,
    oi.freight_value,
    
    -- Business Logic: Tổng giá trị của từng item
    (oi.price + oi.freight_value) AS total_item_value,
    
    o.customer_id,
    o.order_purchase_timestamp
FROM {{ ref('stg_order_items') }} oi
JOIN {{ ref('stg_orders') }} o ON oi.order_id = o.order_id
