SELECT
    order_id,
    customer_id,
    COALESCE(order_status, 'unknown') AS order_status,
    order_purchase_timestamp,
    COALESCE(order_approved_at, order_purchase_timestamp) AS order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date
FROM {{ source('staging', 'orders') }}
