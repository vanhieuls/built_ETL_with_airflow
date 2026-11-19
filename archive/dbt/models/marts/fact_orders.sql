{{ config(materialized='table') }}

SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    
    -- Business Logic: Tính toán số ngày giao trễ (bỏ EXTRACT vì trừ 2 DATE đã trả về số ngày)
    (o.order_delivered_customer_date - o.order_estimated_delivery_date) AS delivery_delay_days,
    
    -- Business Logic: Cờ đánh dấu đơn bị giao trễ
    CASE 
        WHEN o.order_delivered_customer_date > o.order_estimated_delivery_date THEN TRUE 
        ELSE FALSE 
    END AS is_late_delivery,
    
    COALESCE(p.total_payment_value, 0) AS total_payment_value,
    COALESCE(r.average_review_score, 0) AS average_review_score
FROM {{ ref('stg_orders') }} o
LEFT JOIN (
    SELECT order_id, SUM(payment_value) AS total_payment_value 
    FROM {{ ref('stg_payments') }} GROUP BY order_id
) p ON o.order_id = p.order_id
LEFT JOIN (
    SELECT order_id, AVG(review_score) AS average_review_score 
    FROM {{ ref('stg_reviews') }} GROUP BY order_id
) r ON o.order_id = r.order_id