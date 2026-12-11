#!/bin/bash
# Creates the Airflow and Superset metadata databases (runs once, on first start).
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<SQL
CREATE USER airflow WITH PASSWORD '${POSTGRES_PASSWORD}';
CREATE DATABASE airflow OWNER airflow;
CREATE USER superset WITH PASSWORD '${POSTGRES_PASSWORD}';
CREATE DATABASE superset OWNER superset;
SQL
