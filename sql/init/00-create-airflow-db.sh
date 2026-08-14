#!/bin/bash
# Runs once, on first container startup (empty data volume), before the
# .sql scripts in this same directory. Creates a dedicated 'airflow'
# database on the same Postgres instance that hosts the citypulse
# staging/warehouse schemas, per the "Postgres also serves as Airflow's
# metadata DB" requirement.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
    CREATE DATABASE airflow;
EOSQL
