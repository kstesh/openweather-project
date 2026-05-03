-- Runs once, the first time the postgres data volume is initialized.
-- Creates a separate `weather` database alongside the airflow metadata DB
-- so the DAG can write its measurements without polluting Airflow's tables.
SELECT 'CREATE DATABASE weather'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'weather')\gexec
