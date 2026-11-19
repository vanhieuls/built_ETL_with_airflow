SELECT
    customer_id,
    customer_unique_id,
    COALESCE(customer_zip_code_prefix, 0) AS customer_zip_code_prefix,
    INITCAP(TRIM(COALESCE(customer_city, 'Unknown'))) AS customer_city,
    UPPER(TRIM(COALESCE(customer_state, 'NA'))) AS customer_state
FROM {{ source('staging', 'customers') }}
