{{ config(materialized='table') }}

WITH date_spine AS (
    SELECT
        DATE '2016-01-01' + (n || ' days')::interval AS date_day
    FROM generate_series(0, 3000) n
)
SELECT
    date_day::date as date_id,
    EXTRACT(YEAR FROM date_day) as year,
    EXTRACT(MONTH FROM date_day) as month,
    EXTRACT(DAY FROM date_day) as day,
    EXTRACT(QUARTER FROM date_day) as quarter,
    EXTRACT(DOW FROM date_day) as day_of_week
FROM date_spine
