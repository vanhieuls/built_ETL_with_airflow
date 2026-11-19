-- dim_date: a generated calendar. The range comes from DAG params, so you can
-- change it from the "Trigger DAG w/ config" form without touching code.
DROP TABLE IF EXISTS {{ params.target_schema }}.dim_date__new;

CREATE TABLE {{ params.target_schema }}.dim_date__new AS
SELECT
    d::date                         AS date_id,
    EXTRACT(YEAR    FROM d)::int    AS year,
    EXTRACT(QUARTER FROM d)::int    AS quarter,
    EXTRACT(MONTH   FROM d)::int    AS month,
    EXTRACT(DAY     FROM d)::int    AS day,
    EXTRACT(ISODOW  FROM d)::int    AS iso_day_of_week,
    TO_CHAR(d, 'Day')               AS day_name,
    EXTRACT(ISODOW FROM d) IN (6, 7) AS is_weekend
FROM generate_series(
        DATE '{{ params.date_start }}',
        DATE '{{ params.date_end }}',
        INTERVAL '1 day'
     ) AS d;

ALTER TABLE {{ params.target_schema }}.dim_date__new ADD PRIMARY KEY (date_id);

DROP TABLE IF EXISTS {{ params.target_schema }}.dim_date CASCADE;
ALTER TABLE {{ params.target_schema }}.dim_date__new RENAME TO dim_date;
