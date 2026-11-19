-- dim_products (build-then-swap) - joins the PT->EN category translation
DROP TABLE IF EXISTS {{ params.target_schema }}.dim_products__new;

CREATE TABLE {{ params.target_schema }}.dim_products__new AS
SELECT
    p.product_id,
    COALESCE(p.product_category_name, 'unknown')                                 AS category_name_pt,
    COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS category_name_en,
    COALESCE(p.product_photos_qty, 0)  AS product_photos_qty,
    COALESCE(p.product_weight_g, 0)    AS product_weight_g,
    COALESCE(p.product_length_cm, 0)   AS product_length_cm,
    COALESCE(p.product_height_cm, 0)   AS product_height_cm,
    COALESCE(p.product_width_cm, 0)    AS product_width_cm
FROM {{ params.source_schema }}.products p
LEFT JOIN {{ params.source_schema }}.product_category_name_translation t
       ON p.product_category_name = t.product_category_name;

ALTER TABLE {{ params.target_schema }}.dim_products__new ADD PRIMARY KEY (product_id);

DROP TABLE IF EXISTS {{ params.target_schema }}.dim_products CASCADE;
ALTER TABLE {{ params.target_schema }}.dim_products__new RENAME TO dim_products;
