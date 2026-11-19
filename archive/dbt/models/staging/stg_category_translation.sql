SELECT
    product_category_name,
    product_category_name_english
FROM {{ source('staging', 'product_category_name_translation') }}
