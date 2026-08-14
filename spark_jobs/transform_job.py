"""
transform_job.py
=================
Phase 3 - PySpark transformation for the CityPulse pipeline.

Reads staging.weather_raw via JDBC, cleans and types the data (parses the
raw JSON payload, casts numeric fields, removes duplicate readings, handles
missing values, and maps WMO weather codes to categories), builds
warehouse.fact_weather_hourly and the daily aggregate
warehouse.fact_weather_daily, and writes both back to PostgreSQL via JDBC.

Run directly with:  python transform_job.py
(it builds its own local[*] SparkSession -- no external Spark cluster or
spark-submit call is required).
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import timedelta, timezone

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("citypulse.transform")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
JDBC_JAR_PATH = os.environ.get("POSTGRES_JDBC_JAR", "/opt/spark_jars/postgresql-42.7.3.jar")

PG_HOST = os.environ.get("CITYPULSE_POSTGRES_HOST", "postgres")
PG_PORT = os.environ.get("CITYPULSE_POSTGRES_PORT", "5432")
PG_DB = os.environ.get("CITYPULSE_POSTGRES_DB", "citypulse")
PG_USER = os.environ.get("CITYPULSE_POSTGRES_USER", "citypulse")
PG_PASSWORD = os.environ.get("CITYPULSE_POSTGRES_PASSWORD", "citypulse")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# WMO weather_code -> category, per the project spec's mapping table.
WEATHER_CODE_CATEGORIES = {
    0: "Clear",
    1: "Partly cloudy / Overcast", 2: "Partly cloudy / Overcast", 3: "Partly cloudy / Overcast",
    45: "Fog", 48: "Fog",
    **{code: "Drizzle / Rain" for code in range(51, 68)},   # 51-67
    71: "Snow", 72: "Snow", 73: "Snow", 74: "Snow", 75: "Snow", 76: "Snow", 77: "Snow",
    80: "Rain showers", 81: "Rain showers", 82: "Rain showers",
    **{code: "Thunderstorm" for code in range(95, 100)},    # 95-99
}


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("citypulse-transform")
        .master("local[*]")
        .config("spark.jars", JDBC_JAR_PATH)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Edge-case helpers: mixed encodings and mixed datetime formats.
# ---------------------------------------------------------------------------
def _safe_decode(value):
    """
    Defensively normalise text that may have been mis-decoded upstream.

    Everything in this pipeline originates as UTF-8 JSON from Open-Meteo /
    Postgres JSONB, so this is a no-op in normal operation. It exists
    because ingestion inputs in the wild (CSV exports, legacy systems,
    Windows-authored files) are frequently mislabeled ISO-8859-1 text that
    has been decoded as UTF-8 (or vice versa); without this guard a single
    bad byte anywhere in the raw payload would crash the whole Spark job
    with a UnicodeDecodeError instead of degrading gracefully.
    """
    if value is None:
        return None
    if isinstance(value, bytes):
        for encoding in ("utf-8", "iso-8859-1"):
            try:
                return value.decode(encoding)
            except UnicodeDecodeError:
                continue
        return value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        try:
            return value.encode("utf-8").decode("utf-8")
        except UnicodeError:
            return value.encode("iso-8859-1", errors="ignore").decode("utf-8", errors="replace")
    return value


def _parse_reading_time(raw_time, utc_offset_seconds):
    """
    Parse Open-Meteo's local 'current.time' field, tolerating the different
    formats that have been observed in practice: with/without seconds,
    with/without an embedded UTC offset, or (defensively) a bare date.
    Returns an ISO-8601 UTC string, or None if the value is unparseable.
    """
    if not raw_time:
        return None
    try:
        from dateutil import parser as dateutil_parser
    except ImportError:  # pragma: no cover - dependency is always installed
        return None

    try:
        parsed = dateutil_parser.parse(raw_time)
    except (ValueError, OverflowError):
        logger.warning("Unparseable reading time %r; row will fall back to staging value.", raw_time)
        return None

    if parsed.tzinfo is not None:
        return parsed.astimezone(timezone.utc).isoformat()

    offset = utc_offset_seconds if utc_offset_seconds is not None else 0
    try:
        localized = parsed.replace(tzinfo=timezone(timedelta(seconds=int(offset))))
        return localized.astimezone(timezone.utc).isoformat()
    except Exception:
        return None


def weather_code_to_category(code):
    if code is None:
        return "Unknown"
    try:
        return WEATHER_CODE_CATEGORIES.get(int(code), "Unknown")
    except (TypeError, ValueError):
        return "Unknown"


# ---------------------------------------------------------------------------
# Extract (JDBC reads)
# ---------------------------------------------------------------------------
def read_staging(spark: SparkSession):
    logger.info("Reading staging.weather_raw via JDBC from %s", JDBC_URL)
    df = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "staging.weather_raw")
        .options(**JDBC_PROPS)
        .load()
    )
    logger.info("Read %d raw staging rows", df.count())
    return df


def read_dim_city(spark: SparkSession):
    return (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "warehouse.dim_city")
        .options(**JDBC_PROPS)
        .load()
    )


# ---------------------------------------------------------------------------
# Clean / transform
# ---------------------------------------------------------------------------
def clean_readings(staging_df):
    """
    Parse raw_payload JSON, cast types, handle missing values, deduplicate
    on (city_name, reading_time), and map weather_code -> category.
    """
    decode_udf = F.udf(_safe_decode, T.StringType())
    parse_time_udf = F.udf(_parse_reading_time, T.StringType())
    category_udf = F.udf(weather_code_to_category, T.StringType())

    current_schema = T.StructType([
        T.StructField("time", T.StringType()),
        T.StructField("temperature_2m", T.DoubleType()),
        T.StructField("relative_humidity_2m", T.DoubleType()),
        T.StructField("precipitation", T.DoubleType()),
        T.StructField("weather_code", T.IntegerType()),
        T.StructField("wind_speed_10m", T.DoubleType()),
    ])
    payload_schema = T.StructType([
        T.StructField("city_name", T.StringType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("longitude", T.DoubleType()),
        T.StructField("utc_offset_seconds", T.IntegerType()),
        T.StructField("fetched_at", T.StringType()),
        T.StructField("current", current_schema),
    ])

    # raw_payload arrives from JDBC as a JSON-formatted string (jsonb -> text).
    parsed = staging_df.withColumn("payload", F.from_json(F.col("raw_payload"), payload_schema))

    typed = (
        parsed
        .withColumn("city_name_clean", decode_udf(F.coalesce(F.col("payload.city_name"), F.col("city_name"))))
        .withColumn(
            "reading_time_resolved",
            F.coalesce(
                F.to_timestamp(parse_time_udf(F.col("payload.current.time"), F.col("payload.utc_offset_seconds"))),
                F.col("reading_time"),  # fall back to the value staging already resolved
            ),
        )
        .withColumn("temperature_c", F.col("payload.current.temperature_2m").cast(T.DoubleType()))
        .withColumn("humidity_pct", F.col("payload.current.relative_humidity_2m").cast(T.DoubleType()))
        .withColumn("precipitation_mm", F.col("payload.current.precipitation").cast(T.DoubleType()))
        .withColumn("wind_speed_kmh", F.col("payload.current.wind_speed_10m").cast(T.DoubleType()))
        .withColumn("weather_code", F.col("payload.current.weather_code").cast(T.IntegerType()))
        .drop("city_name", "reading_time")
        .withColumnRenamed("city_name_clean", "city_name")
        .withColumnRenamed("reading_time_resolved", "reading_time")
    )

    # Missing values: precipitation is physically 0mm when absent; a
    # missing temperature/humidity/wind_speed/reading_time makes the row
    # unusable for analytics, so those rows are dropped.
    filled = typed.fillna({"precipitation_mm": 0.0})
    essential_cols = ["city_name", "reading_time", "temperature_c", "humidity_pct", "wind_speed_kmh"]
    valid = filled.dropna(subset=essential_cols)

    with_category = valid.withColumn("weather_category", category_udf(F.col("weather_code")))

    # De-duplicate same city + reading_time, keeping the most recently
    # ingested version. The staging unique constraint already prevents most
    # duplicates; this makes the job correct even if staging ever contains
    # duplicates loaded through another path (e.g. a manual backfill).
    window = Window.partitionBy("city_name", "reading_time").orderBy(F.col("ingested_at").desc())
    deduped = (
        with_category.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return deduped.select(
        "city_name", "reading_time", "temperature_c", "humidity_pct",
        "precipitation_mm", "wind_speed_kmh", "weather_category",
    )


def build_fact_hourly(clean_df, dim_city_df):
    return clean_df.join(
        dim_city_df.select("city_id", "city_name"),
        on="city_name",
        how="inner",
    ).select(
        "city_id", "reading_time", "temperature_c", "humidity_pct",
        "precipitation_mm", "wind_speed_kmh", "weather_category",
    )


def build_fact_daily(fact_hourly_df):
    with_date = fact_hourly_df.withColumn("reading_date", F.to_date("reading_time"))

    agg = with_date.groupBy("city_id", "reading_date").agg(
        F.min("temperature_c").alias("min_temperature_c"),
        F.max("temperature_c").alias("max_temperature_c"),
        F.avg("temperature_c").alias("avg_temperature_c"),
        F.sum("precipitation_mm").alias("total_precipitation_mm"),
        F.avg("wind_speed_kmh").alias("avg_wind_speed_kmh"),
    )

    # Dominant weather category per city/day = the most frequent category
    # that day (ties broken alphabetically for determinism).
    category_counts = with_date.groupBy("city_id", "reading_date", "weather_category").agg(
        F.count(F.lit(1)).alias("category_count")
    )
    rank_window = Window.partitionBy("city_id", "reading_date").orderBy(
        F.col("category_count").desc(), F.col("weather_category").asc()
    )
    dominant = (
        category_counts.withColumn("_rk", F.row_number().over(rank_window))
        .filter(F.col("_rk") == 1)
        .select("city_id", "reading_date", F.col("weather_category").alias("dominant_weather_category"))
    )

    return agg.join(dominant, on=["city_id", "reading_date"], how="left")


# ---------------------------------------------------------------------------
# Load (JDBC writes)
# ---------------------------------------------------------------------------
def write_table(df, table_name: str):
    """
    Overwrite mode is used deliberately here: both fact tables are fully
    re-derivable from staging on every run (a pure, idempotent batch
    recompute), data volumes are tiny (5 cities x hourly readings), and
    overwrite avoids the added complexity of a MERGE/upsert statement for a
    job that runs once a day over the whole history. See the project report
    for the overwrite-vs-upsert trade-off discussion.
    """
    row_count = df.count()
    logger.info("Writing %d rows to %s (mode=overwrite)", row_count, table_name)
    (
        df.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table_name)
        .options(**JDBC_PROPS)
        .mode("overwrite")
        .option("truncate", "true")
        .save()
    )


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        staging_df = read_staging(spark)
        dim_city_df = read_dim_city(spark)

        if staging_df.rdd.isEmpty():
            logger.warning("staging.weather_raw is empty; nothing to transform yet.")
            return

        clean_df = clean_readings(staging_df).cache()
        fact_hourly_df = build_fact_hourly(clean_df, dim_city_df).cache()
        fact_daily_df = build_fact_daily(fact_hourly_df)

        write_table(fact_hourly_df, "warehouse.fact_weather_hourly")
        write_table(fact_daily_df, "warehouse.fact_weather_daily")

        logger.info("Transform job completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("transform_job failed")
        sys.exit(1)
