"""One-shot setup DAG + factory invocations for per-city ingestion DAGs.

This module does two things at parse time:

1. Declares ``weather_start_dag`` (``@once``): creates the Postgres ``measures``
   table and probes the OpenWeather API.
2. Calls ``create_ingestion_dag`` once per city in ``CITIES``, registering the
   resulting DAGs (``weather_ingestion_dag_<city>``) into module globals so the
   DAG processor discovers them as siblings.
"""

from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.models import Variable
from airflow.models.param import Param
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.sensors.http import HttpSensor

from weather_ingestion_dag import CITIES, create_ingestion_dag

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
}

PROBE_CITY = "Lviv"
PROBE_LAT, PROBE_LON = CITIES[PROBE_CITY]["lat"], CITIES[PROBE_CITY]["lon"]


@dag(
    dag_id="weather_start_dag",
    schedule="@once",
    start_date=datetime(2026, 5, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["weather", "setup"],
    params={
        "openweather_endpoint": Param(
            "data/3.0/onecall/timemachine", type="string"
        ),
        "probe_lat": Param(PROBE_LAT, type="number"),
        "probe_lon": Param(PROBE_LON, type="number"),
    },
)
def weather_start_dag():
    db_create = SQLExecuteQueryOperator(
        task_id="create_table_postgres",
        conn_id="postgres_weather",
        sql="""
            CREATE TABLE IF NOT EXISTS measures (
                city       TEXT,
                timestamp  TIMESTAMPTZ,
                lat        DOUBLE PRECISION,
                lon        DOUBLE PRECISION,
                temp       DOUBLE PRECISION,
                humidity   DOUBLE PRECISION,
                cloudiness DOUBLE PRECISION,
                wind_speed DOUBLE PRECISION,
                PRIMARY KEY (city, timestamp)
            );
        """,
    )

    check_api = HttpSensor(
        task_id="check_api",
        http_conn_id="http_weather",
        endpoint="{{ params.openweather_endpoint }}",
        retries=5,
        retry_delay=timedelta(minutes=1),
        request_params={
            "appid": Variable.get("WEATHER_API_KEY"),
            "lat": "{{ params.probe_lat }}",
            "lon": "{{ params.probe_lon }}",
            "dt": "{{ (data_interval_end.replace(hour=12, minute=0, second=0)).timestamp() | int }}",
        },
    )

    db_create >> check_api


weather_start_dag()


for _city, _coords in CITIES.items():
    _dag_id = f"weather_ingestion_dag_{_city.lower()}"
    globals()[_dag_id] = create_ingestion_dag(
        dag_id=_dag_id,
        city=_city,
        lat=_coords["lat"],
        lon=_coords["lon"],
        schedule="@daily",
        default_args=DEFAULT_ARGS,
    )
