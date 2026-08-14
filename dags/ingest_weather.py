"""
ingest_weather DAG
===================
Phase 2 of the CityPulse pipeline: Extract -> Buffer -> Load.

  1. get_weather(city) calls the Open-Meteo forecast API for one city and
     returns its "current" reading.
  2. produce_weather_readings() loops over the five fixed cities and
     publishes one JSON message per city to the Kafka topic `weather_raw`.
  3. load_staging_from_kafka() consumes any new messages from `weather_raw`
     and inserts them, unchanged, into staging.weather_raw.

Runs hourly (@hourly), with retries + a retry delay on every task, as
required by the spec. Loading into staging is idempotent: a unique
(city_name, reading_time) constraint plus manually-committed Kafka offsets
(only committed after the DB transaction succeeds) mean re-running a task
after a partial failure never creates duplicate rows.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone

import requests
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_FIELDS = "temperature_2m,relative_humidity_2m,precipitation,weather_code,wind_speed_10m"

# Fixed cities -- do not change, per project spec.
CITIES = [
    {"city_name": "Colombo", "latitude": 6.9271, "longitude": 79.8612},
    {"city_name": "London", "latitude": 51.5072, "longitude": -0.1276},
    {"city_name": "New York", "latitude": 40.7128, "longitude": -74.0060},
    {"city_name": "Tokyo", "latitude": 35.6895, "longitude": 139.6917},
    {"city_name": "Sydney", "latitude": -33.8688, "longitude": 151.2093},
]

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "weather_raw")
KAFKA_CONSUMER_GROUP = os.environ.get("KAFKA_CONSUMER_GROUP", "citypulse-staging-loader")

PG_HOST = os.environ.get("CITYPULSE_POSTGRES_HOST", "postgres")
PG_PORT = int(os.environ.get("CITYPULSE_POSTGRES_PORT", "5432"))
PG_DB = os.environ.get("CITYPULSE_POSTGRES_DB", "citypulse")
PG_USER = os.environ.get("CITYPULSE_POSTGRES_USER", "citypulse")
PG_PASSWORD = os.environ.get("CITYPULSE_POSTGRES_PASSWORD", "citypulse")


# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------
def get_weather(city: dict, timeout: int = 15) -> dict:
    """
    Call the Open-Meteo forecast endpoint for a single city and return its
    "current" object enriched with the city's identity and a UTC fetch
    timestamp.

    Raises requests.RequestException on network/HTTP errors, and ValueError
    if the response is missing the expected "current" block.
    """
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "current": CURRENT_FIELDS,
        "timezone": "auto",
    }
    response = requests.get(OPEN_METEO_URL, params=params, timeout=timeout)
    response.raise_for_status()
    payload = response.json()

    current = payload.get("current")
    if not current:
        raise ValueError(
            f"No 'current' block in Open-Meteo response for {city['city_name']}: {payload}"
        )

    required_fields = {
        "time", "temperature_2m", "relative_humidity_2m",
        "precipitation", "weather_code", "wind_speed_10m",
    }
    missing = required_fields - current.keys()
    if missing:
        logger.warning(
            "Open-Meteo response for %s is missing fields %s -- storing what we have.",
            city["city_name"], missing,
        )

    return {
        "city_name": city["city_name"],
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "utc_offset_seconds": payload.get("utc_offset_seconds", 0),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "current": current,
    }


def _resolve_reading_time(reading: dict) -> datetime:
    """
    Resolve the true UTC instant of a reading from Open-Meteo's local
    'current.time' field (local because the request uses timezone=auto).

    Handles mixed datetime formats defensively: with or without seconds,
    with or without an already-embedded UTC offset. dateutil.parser copes
    with all of these; if the parsed value is naive we localise it using
    utc_offset_seconds before converting to UTC.
    """
    from dateutil import parser as dateutil_parser

    raw_time = reading["current"]["time"]
    parsed = dateutil_parser.parse(raw_time)

    if parsed.tzinfo is not None:
        return parsed.astimezone(timezone.utc)

    offset_seconds = reading.get("utc_offset_seconds") or 0
    localized = parsed.replace(tzinfo=timezone(timedelta(seconds=offset_seconds)))
    return localized.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "citypulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="ingest_weather",
    description="Hourly Extract-Buffer-Load: Open-Meteo -> Kafka(weather_raw) -> staging.weather_raw",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["citypulse", "ingestion"],
)
def ingest_weather():

    @task(retries=2, retry_delay=timedelta(minutes=2))
    def produce_weather_readings() -> int:
        """Fetch all 5 cities and publish one Kafka message per city."""
        from kafka import KafkaProducer
        from kafka.errors import KafkaError

        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",
            retries=3,
            linger_ms=100,
        )

        published = 0
        failed_cities = []
        try:
            for city in CITIES:
                try:
                    reading = get_weather(city)
                except Exception as exc:
                    logger.error("Failed to fetch weather for %s: %s", city["city_name"], exc)
                    failed_cities.append(city["city_name"])
                    continue

                try:
                    future = producer.send(KAFKA_TOPIC, key=city["city_name"], value=reading)
                    future.get(timeout=15)  # block until the broker acknowledges
                    published += 1
                    logger.info("Published reading for %s", city["city_name"])
                except KafkaError as exc:
                    logger.error("Failed to publish reading for %s: %s", city["city_name"], exc)
                    failed_cities.append(city["city_name"])
        finally:
            producer.flush(timeout=15)
            producer.close(timeout=15)

        if published == 0:
            raise AirflowException(f"No weather readings could be published. Failures: {failed_cities}")

        if failed_cities:
            logger.warning("Completed with partial failures for cities: %s", failed_cities)

        return published

    @task(retries=2, retry_delay=timedelta(minutes=2))
    def load_staging_from_kafka(published_count: int) -> int:
        """Consume new weather_raw messages and load them into staging.weather_raw."""
        import psycopg2
        from kafka import KafkaConsumer
        from psycopg2.extras import Json

        logger.info("Loading staging table; %d messages were published upstream.", published_count)

        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=KAFKA_CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            consumer_timeout_ms=10000,  # stop polling after 10s with no new messages
        )
        consumer.subscribe([KAFKA_TOPIC])

        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD,
        )
        conn.autocommit = False

        inserted, duplicates, unparseable = 0, 0, 0
        cur = None
        try:
            cur = conn.cursor()
            for message in consumer:
                reading = message.value
                try:
                    reading_time = _resolve_reading_time(reading)
                except Exception as exc:
                    logger.error("Could not resolve reading_time for message %s: %s", reading, exc)
                    unparseable += 1
                    continue

                cur.execute(
                    """
                    INSERT INTO staging.weather_raw
                        (city_name, latitude, longitude, reading_time, raw_payload)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (city_name, reading_time) DO NOTHING
                    """,
                    (
                        reading["city_name"],
                        reading["latitude"],
                        reading["longitude"],
                        reading_time,
                        Json(reading),
                    ),
                )
                if cur.rowcount == 1:
                    inserted += 1
                else:
                    duplicates += 1

            conn.commit()
            # Only commit Kafka offsets once the DB transaction has
            # succeeded, so a mid-batch failure re-reads the same messages
            # on retry instead of silently losing them -- the unique
            # constraint above then makes that re-read a no-op (idempotent).
            consumer.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if cur is not None:
                cur.close()
            conn.close()
            consumer.close()

        logger.info(
            "Staging load complete: %d inserted, %d duplicates skipped, %d unparseable.",
            inserted, duplicates, unparseable,
        )
        return inserted

    load_staging_from_kafka(produce_weather_readings())


ingest_weather()
