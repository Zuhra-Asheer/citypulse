-- ---------------------------------------------------------------------------
-- staging schema: raw data, exactly as received from Kafka. Nothing here is
-- cleaned or transformed -- that happens in the PySpark job (Phase 3).
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.weather_raw (
    id            BIGSERIAL PRIMARY KEY,
    city_name     TEXT NOT NULL,
    latitude      DOUBLE PRECISION NOT NULL,
    longitude     DOUBLE PRECISION NOT NULL,
    -- Timestamp of the reading itself (extracted from the raw payload only
    -- to support idempotent, deduplicated loading -- the payload values
    -- themselves are stored unmodified in raw_payload below).
    reading_time  TIMESTAMPTZ NOT NULL,
    raw_payload   JSONB NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_staging_city_reading UNIQUE (city_name, reading_time)
);

CREATE INDEX IF NOT EXISTS idx_staging_weather_raw_city_time
    ON staging.weather_raw (city_name, reading_time);

CREATE INDEX IF NOT EXISTS idx_staging_weather_raw_ingested_at
    ON staging.weather_raw (ingested_at);
