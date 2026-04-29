#!/bin/bash
set -e

DB_PATH="${AIRFLOW_HOME}/data/weather.db"

# Create an empty weather.db only on first run
if [ ! -f "$DB_PATH" ]; then
  echo "[entrypoint] Creating empty weather.db at $DB_PATH ..."
  python3 -c "import sqlite3; sqlite3.connect('${DB_PATH}').close()"
  echo "[entrypoint] weather.db created."
else
  echo "[entrypoint] weather.db already exists — skipping."
fi

# Hand off to Airflow Standalone
exec airflow standalone
