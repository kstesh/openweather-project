FROM python:3.11-slim

# System dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    sqlite3 \
    && rm -rf /var/lib/apt/lists/*

# Install virtualenv
RUN pip install --no-cache-dir virtualenv

WORKDIR /opt/airflow-env

# Step 1: Setup virtualenv
RUN virtualenv -p python3 venv

# Put the venv on PATH permanently so that every subprocess spawned by
# "airflow standalone" (scheduler, triggerer, dag-processor, api-server)
# can resolve the plain "airflow" command without an active venv shell.
ENV PATH="/opt/airflow-env/venv/bin:$PATH"

# Step 2: Install Airflow + SQLite provider inside the virtualenv
# Constraint file pins transitive deps for reproducibility
ARG AIRFLOW_VERSION=3.1.7
ARG PYTHON_VERSION=3.11
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "apache-airflow-providers-sqlite" \
    "apache-airflow-providers-http" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Create airflow home, dags folder, and persistent data folder for SQLite DBs
ENV AIRFLOW_HOME=/opt/airflow
RUN mkdir -p ${AIRFLOW_HOME}/dags ${AIRFLOW_HOME}/data

# Copy entrypoint that seeds the sample DB then starts Airflow
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

# Expose Airflow webserver port
EXPOSE 8080

# Step 3: Run entrypoint → Airflow Standalone
ENTRYPOINT ["/entrypoint.sh"]
