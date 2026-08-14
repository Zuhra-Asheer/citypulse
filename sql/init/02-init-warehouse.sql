-- ---------------------------------------------------------------------------
-- warehouse schema: clean, analytics-ready star schema populated by the
-- PySpark transform job (Phase 3). dim_city is seeded once here since the
-- five cities are fixed for every group; fact tables start empty and are
-- (re)written by the daily transform_weather DAG.
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.dim_city (
    city_id    SERIAL PRIMARY KEY,
    city_name  TEXT NOT NULL UNIQUE,
    latitude   DOUBLE PRECISION NOT NULL,
    longitude  DOUBLE PRECISION NOT NULL
);

INSERT INTO warehouse.dim_city (city_name, latitude, longitude) VALUES
    ('Colombo',  6.9271,   79.8612),
    ('London',   51.5072,  -0.1276),
    ('New York', 40.7128,  -74.0060),
    ('Tokyo',    35.6895,  139.6917),
    ('Sydney',  -33.8688,  151.2093)
ON CONFLICT (city_name) DO NOTHING;

CREATE TABLE IF NOT EXISTS warehouse.fact_weather_hourly (
    city_id           INTEGER NOT NULL REFERENCES warehouse.dim_city (city_id),
    reading_time      TIMESTAMPTZ NOT NULL,
    temperature_c     DOUBLE PRECISION,
    humidity_pct      DOUBLE PRECISION,
    precipitation_mm  DOUBLE PRECISION,
    wind_speed_kmh    DOUBLE PRECISION,
    weather_category  TEXT,
    PRIMARY KEY (city_id, reading_time)
);

CREATE INDEX IF NOT EXISTS idx_fact_weather_hourly_time
    ON warehouse.fact_weather_hourly (reading_time);

CREATE TABLE IF NOT EXISTS warehouse.fact_weather_daily (
    city_id                     INTEGER NOT NULL REFERENCES warehouse.dim_city (city_id),
    reading_date                DATE NOT NULL,
    min_temperature_c           DOUBLE PRECISION,
    max_temperature_c           DOUBLE PRECISION,
    avg_temperature_c           DOUBLE PRECISION,
    total_precipitation_mm      DOUBLE PRECISION,
    avg_wind_speed_kmh          DOUBLE PRECISION,
    dominant_weather_category   TEXT,
    PRIMARY KEY (city_id, reading_date)
);

CREATE INDEX IF NOT EXISTS idx_fact_weather_daily_date
    ON warehouse.fact_weather_daily (reading_date);
