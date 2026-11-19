SELECT
    seller_id,
    COALESCE(seller_zip_code_prefix, 0) AS seller_zip_code_prefix,
    INITCAP(TRIM(COALESCE(seller_city, 'Unknown'))) AS seller_city,
    UPPER(TRIM(COALESCE(seller_state, 'NA'))) AS seller_state
FROM {{ source('staging', 'sellers') }}
