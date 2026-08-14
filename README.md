# CityPulse: A Weather Analytics Pipeline

An end-to-end data engineering project that collects live weather data for
five cities, moves it through Kafka, transforms it with PySpark, and
answers analytical questions with SQL. Everything runs locally with Docker
Compose.

## Architecture

```
                     hourly (@hourly)
 Open-Meteo API  ------------------------>  Airflow DAG: ingest_weather
 (5 fixed cities)                                 |
                                                   |  1. produce_weather_readings
                                                   v
                                          Kafka topic: weather_raw
                                                   |
                                                   |  2. load_staging_from_kafka
                                                   v
                                    PostgreSQL: staging.weather_raw
                                          (raw JSON, unchanged)
                                                   |
                     daily (@daily)                |
                     Airflow DAG: transform_weather |
                                                   v
                                   PySpark job (local[*] mode)
                             reads staging via JDBC, cleans, aggregates,
                                   writes warehouse via JDBC
                                                   |
                                                   v
                     PostgreSQL: warehouse.dim_city
                                  warehouse.fact_weather_hourly
                                  warehouse.fact_weather_daily
                                                   |
                                                   v
                                   sql/analytics.sql (5 questions)
```

## Components

| Component | Role |
|---|---|
| **PostgreSQL** (`postgres` service) | Hosts two application schemas (`staging`, `warehouse`) in the `citypulse` database, and a separate `airflow` database used as Airflow's own metadata store. |
| **Apache Kafka** (`kafka` service) | Single-broker, KRaft-mode (no ZooKeeper) Kafka. One topic, `weather_raw`, buffers readings between the producer and the staging loader. |
| **Apache Airflow** (`airflow-webserver` + `airflow-scheduler`) | Runs two DAGs: `ingest_weather` (hourly) and `transform_weather` (daily). Built from a custom image (`airflow/Dockerfile`) with Java, the Postgres JDBC driver, PySpark, and `kafka-python` pre-installed. |
| **PySpark job** (`spark_jobs/transform_job.py`) | Runs *inside* the Airflow container in local mode (no separate Spark cluster). Reads `staging.weather_raw` via JDBC, cleans/casts/dedupes it, maps WMO weather codes to categories, and writes the two warehouse fact tables back via JDBC. |
| **`sql/init/`** | Runs automatically the first time the Postgres container starts: creates the `airflow` database, the `staging` schema/table, and the `warehouse` schema/tables (with `dim_city` pre-seeded). |
| **`sql/analytics.sql`** | The five required analytical queries over the warehouse schema. |

## Prerequisites

- Docker Desktop (or Docker Engine + Compose v2) — `docker compose version` should work
- ~4 GB of free RAM for Docker (Kafka + Postgres + 2x Airflow containers)
- VS Code with the "Docker" and "Python" extensions (optional, but nice for editing/inspecting)
- Internet access on first build (to download base images, the Postgres JDBC driver, and pip packages)

## Running it from scratch

All commands below are run from the project root (the folder containing
`docker-compose.yml`) in a terminal — VS Code's integrated terminal
(`` Ctrl+` ``) works fine.

### 1. Open the project in VS Code

```bash
cd citypulse
code .
```

### 2. Review/adjust the `.env` file

A working `.env` is already included (default credentials `citypulse` /
`citypulse`, Airflow admin `admin` / `admin`). Change these before using the
project outside of local coursework use.

### 3. Build and start everything

```bash
docker compose build
docker compose up -d
```

This will, in order:
1. Start `postgres` and `kafka`, waiting until both report healthy.
2. Run `airflow-init` once, to initialise the Airflow metadata DB and create
   the admin user, then exit (this is expected — `docker compose ps` will
   show it as `Exited (0)`).
3. Start `airflow-webserver` and `airflow-scheduler`.

Watch the logs until the webserver is healthy:

```bash
docker compose logs -f airflow-webserver
```

Look for `Listening at: http://0.0.0.0:8080`, then `Ctrl+C` to stop
following logs (the containers keep running).

### 4. Verify the environment (Phase 1 check)

```bash
docker compose ps
```

You should see `postgres`, `kafka`, `airflow-webserver`, and
`airflow-scheduler` all `Up` / `healthy`.

Open the Airflow UI: **http://localhost:8080** — log in with the admin
credentials from `.env` (default `admin` / `admin`). You should see two
DAGs listed: `ingest_weather` and `transform_weather`.

Check Postgres directly:

```bash
docker compose exec postgres psql -U citypulse -d citypulse -c "\dt staging.*"
docker compose exec postgres psql -U citypulse -d citypulse -c "\dt warehouse.*"
docker compose exec postgres psql -U citypulse -d citypulse -c "SELECT * FROM warehouse.dim_city;"
```

### 5. Turn the DAGs on and let data accumulate

In the Airflow UI, un-pause both `ingest_weather` and `transform_weather`
using the toggle on the left of each DAG row. `ingest_weather` will run
immediately (catchup is off, but the first scheduled run fires right away)
and then hourly after that.

You can also trigger a run manually to test immediately, using the ▶ button
in the UI, or from the terminal:

```bash
docker compose exec airflow-webserver airflow dags trigger ingest_weather
```

**Start this early** — the analytics queries need several days of hourly
history to be meaningful. Leave Docker Desktop running (or re-run
`docker compose up -d` each time you resume work; data persists in the
`postgres_data`/`kafka_data` volumes between restarts).

### 6. Check ingestion is working

```bash
docker compose exec postgres psql -U citypulse -d citypulse \
  -c "SELECT city_name, reading_time, ingested_at FROM staging.weather_raw ORDER BY ingested_at DESC LIMIT 10;"
```

You should see up to 5 new rows (one per city) after each successful
`ingest_weather` run.

### 7. Run the transform manually (don't wait for the daily schedule)

```bash
docker compose exec airflow-webserver airflow dags trigger transform_weather
```

Then check the warehouse tables:

```bash
docker compose exec postgres psql -U citypulse -d citypulse \
  -c "SELECT * FROM warehouse.fact_weather_hourly ORDER BY reading_time DESC LIMIT 10;"
docker compose exec postgres psql -U citypulse -d citypulse \
  -c "SELECT * FROM warehouse.fact_weather_daily ORDER BY reading_date DESC LIMIT 10;"
```

You can also run the Spark job directly (without going through Airflow) for
quick iteration while developing:

```bash
docker compose exec airflow-webserver python /opt/airflow/spark_jobs/transform_job.py
```

### 8. Run the analytics queries

```bash
docker compose exec -T postgres psql -U citypulse -d citypulse < sql/analytics.sql
```

Or open any SQL client (VS Code's "PostgreSQL" / "SQLTools" extension, DBeaver,
TablePlus, `psql` itself) and connect to:

- Host: `localhost`, Port: `5432`, Database: `citypulse`, User/Password: from `.env`

and run the queries in `sql/analytics.sql` individually to capture evidence
(screenshots or exported result tables) for the report.

### 9. Watch Kafka messages flow (for the demo)

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic weather_raw \
  --from-beginning \
  --max-messages 5
```

### 10. Stopping / resetting

Stop containers, keep data:
```bash
docker compose down
```

Stop containers and wipe all data (fresh start, re-runs the init SQL):
```bash
docker compose down -v
```

## Troubleshooting

- **`airflow-webserver` keeps restarting** — check `docker compose logs airflow-webserver`; it usually means `airflow-init` hasn't finished migrating the DB yet, or Postgres wasn't healthy in time. `docker compose up -d` again once `postgres` is healthy.
- **DAG import errors in the Airflow UI** — click "DAG Import Errors" at the top of the DAGs list; it shows the Python traceback directly. Most common cause: a typo after editing a DAG file (they're bind-mounted from `./dags`, so changes are picked up automatically within ~30s, no rebuild needed).
- **Kafka not healthy / `kafka-topics.sh` errors on startup** — first boot can take 15-20s; give the healthcheck retries time before assuming it's broken.
- **`transform_weather` fails with "staging.weather_raw is empty"** — this is expected before `ingest_weather` has run at least once; trigger `ingest_weather` first.
- **Rebuilding after editing `airflow/Dockerfile` or `requirements.txt`** — run `docker compose build airflow-init airflow-webserver airflow-scheduler` (or just `docker compose build`) then `docker compose up -d`.

## Design notes (see the report for full discussion)

- **Overwrite vs upsert**: the PySpark job overwrites both warehouse fact
  tables on every run rather than upserting, because they are fully
  re-derivable from `staging.weather_raw` (a pure batch recompute), data
  volumes are tiny, and this avoids extra `MERGE`/`ON CONFLICT` complexity
  for a job that runs once a day over the whole history.
- **Idempotent staging load**: a unique `(city_name, reading_time)`
  constraint on `staging.weather_raw`, combined with only committing Kafka
  consumer offsets after the DB transaction commits, means re-running the
  consumer task after a partial failure can never create duplicate rows.
- **Mixed datetime formats**: Open-Meteo's `current.time` is a *local*
  timestamp (because the API is called with `timezone=auto`) whose exact
  string format isn't guaranteed. Both the ingestion consumer and the Spark
  job parse it with `dateutil.parser` (tolerant of varying formats) and
  localise it using the API's `utc_offset_seconds` before converting to UTC.
