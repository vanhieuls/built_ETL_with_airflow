-- dim_sellers (build-then-swap)
DROP TABLE IF EXISTS {{ params.target_schema }}.dim_sellers__new;

CREATE TABLE {{ params.target_schema }}.dim_sellers__new AS
SELECT
    seller_id,
    COALESCE(seller_zip_code_prefix, 0)              AS seller_zip_code_prefix,
    INITCAP(TRIM(COALESCE(seller_city, 'Unknown')))  AS seller_city,
    UPPER(TRIM(COALESCE(seller_state, 'NA')))        AS seller_state
FROM {{ params.source_schema }}.sellers;

ALTER TABLE {{ params.target_schema }}.dim_sellers__new ADD PRIMARY KEY (seller_id);

DROP TABLE IF EXISTS {{ params.target_schema }}.dim_sellers CASCADE;
ALTER TABLE {{ params.target_schema }}.dim_sellers__new RENAME TO dim_sellers;
