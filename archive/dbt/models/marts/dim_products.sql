{{ config(materialized='table') }}

SELECT
    p.product_id,
    p.product_category_name AS category_name_pt,
    COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS category_name_en,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm
FROM {{ ref('stg_products') }} p
LEFT JOIN {{ ref('stg_category_translation') }} t 
    ON p.product_category_name = t.product_category_name
