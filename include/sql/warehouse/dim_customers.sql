-- dim_customers  (build-then-swap: idempotent + readers never see half a table)
-- Rendered by Jinja before execution: {{ params.target_schema }} etc.
DROP TABLE IF EXISTS {{ params.target_schema }}.dim_customers__new;

CREATE TABLE {{ params.target_schema }}.dim_customers__new AS
SELECT
    customer_id,
    customer_unique_id,
    COALESCE(customer_zip_code_prefix, 0)              AS customer_zip_code_prefix,
    INITCAP(TRIM(COALESCE(customer_city, 'Unknown')))  AS customer_city,
    UPPER(TRIM(COALESCE(customer_state, 'NA')))        AS customer_state
FROM {{ params.source_schema }}.customers;

ALTER TABLE {{ params.target_schema }}.dim_customers__new ADD PRIMARY KEY (customer_id);

DROP TABLE IF EXISTS {{ params.target_schema }}.dim_customers CASCADE;
ALTER TABLE {{ params.target_schema }}.dim_customers__new RENAME TO dim_customers;
