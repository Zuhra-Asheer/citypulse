-- ---------------------------------------------------------------------------
-- CityPulse Phase 4 analytics queries.
-- Run against the `citypulse` database, e.g.:
--   docker compose exec postgres psql -U citypulse -d citypulse -f /dev/stdin < sql/analytics.sql
-- or paste each query into any SQL client connected to localhost:5432.
-- ---------------------------------------------------------------------------

-- Q1: Which city was hottest and which was coldest on each day?
WITH ranked AS (
    SELECT
        f.reading_date,
        c.city_name,
        f.max_temperature_c,
        f.min_temperature_c,
        RANK() OVER (PARTITION BY f.reading_date ORDER BY f.max_temperature_c DESC) AS hottest_rank,
        RANK() OVER (PARTITION BY f.reading_date ORDER BY f.min_temperature_c ASC)  AS coldest_rank
    FROM warehouse.fact_weather_daily f
    JOIN warehouse.dim_city c ON c.city_id = f.city_id
)
SELECT
    reading_date,
    MAX(CASE WHEN hottest_rank = 1 THEN city_name END)        AS hottest_city,
    MAX(CASE WHEN hottest_rank = 1 THEN max_temperature_c END) AS hottest_temp_c,
    MAX(CASE WHEN coldest_rank = 1 THEN city_name END)        AS coldest_city,
    MAX(CASE WHEN coldest_rank = 1 THEN min_temperature_c END) AS coldest_temp_c
FROM ranked
GROUP BY reading_date
ORDER BY reading_date;


-- Q2: What is each city's average daily temperature range (max - min)?
SELECT
    c.city_name,
    ROUND(AVG(f.max_temperature_c - f.min_temperature_c)::numeric, 2) AS avg_daily_temp_range_c
FROM warehouse.fact_weather_daily f
JOIN warehouse.dim_city c ON c.city_id = f.city_id
GROUP BY c.city_name
ORDER BY avg_daily_temp_range_c DESC;


-- Q3: Which city had the most total precipitation over the collection period?
SELECT
    c.city_name,
    ROUND(SUM(f.total_precipitation_mm)::numeric, 2) AS total_precipitation_mm
FROM warehouse.fact_weather_daily f
JOIN warehouse.dim_city c ON c.city_id = f.city_id
GROUP BY c.city_name
ORDER BY total_precipitation_mm DESC;


-- Q4: Which city is the windiest on average?
SELECT
    c.city_name,
    ROUND(AVG(f.avg_wind_speed_kmh)::numeric, 2) AS avg_wind_speed_kmh
FROM warehouse.fact_weather_daily f
JOIN warehouse.dim_city c ON c.city_id = f.city_id
GROUP BY c.city_name
ORDER BY avg_wind_speed_kmh DESC;


-- Q5: How many hours of each weather category did each city record?
SELECT
    c.city_name,
    h.weather_category,
    COUNT(*) AS hours_recorded
FROM warehouse.fact_weather_hourly h
JOIN warehouse.dim_city c ON c.city_id = h.city_id
GROUP BY c.city_name, h.weather_category
ORDER BY c.city_name, hours_recorded DESC;
