import logging
from datetime import datetime, timedelta

from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.http.operators.http import HttpOperator
from airflow.sdk import DAG, Asset

log = logging.getLogger(__name__)

URI = "weather-project-data/raw/"
RAW_BUCKET, _, RAW_PREFIX = URI.partition("/")
WEATHER_RAW_ASSET = Asset(name="weather_raw", uri=f"gs://{URI}")

CITIES: dict[str, dict[str, float]] = {
    "Lviv":      {"lat": 49.8397, "lon": 24.0297},
    "Kyiv":      {"lat": 50.4501, "lon": 30.5234},
    "Kharkiv":   {"lat": 49.9935, "lon": 36.2304},
    "Odesa":     {"lat": 46.4825, "lon": 30.7233},
    "Zhmerynka": {"lat": 49.0376, "lon": 28.1134},
}


GCS_CONN_ID = "google_cloud_default"
HTTP_CONN_ID = "http_weather"


def _store_raw_to_gcs(**context) -> None:
    params = context["params"]
    ti = context["ti"]
    ds = context["ds"]
    object_name = f"{RAW_PREFIX}{params['city'].lower()}-{ds}-raw.json"
    payload = ti.xcom_pull(task_ids="extract_weather")

    GCSHook(gcp_conn_id=GCS_CONN_ID).upload(
        bucket_name=RAW_BUCKET,
        object_name=object_name,
        data=payload,
        mime_type="application/json",
    )
    log.info("Stored raw payload at gs://%s/%s", RAW_BUCKET, object_name)


def create_ingestion_dag(
    *,
    dag_id: str,
    city: str,
    lat: float,
    lon: float,
    schedule: str = "@daily",
    start_date: datetime | None = None,
    default_args: dict | None = None,
) -> DAG:
    """Build one ingestion DAG for a single city."""

    with DAG(
        dag_id=dag_id,
        schedule=schedule,
        start_date=start_date or datetime(2026, 5, 1),
        catchup=False,
        default_args=default_args or {},
        tags=["weather", "ingestion", city.lower()],
        params={
            "city": Param(city, type="string"),
            "lat": Param(lat, type="number"),
            "lon": Param(lon, type="number"),
            "openweather_endpoint": Param(
                "data/3.0/onecall/timemachine", type="string"
            ),
        },
    ) as dag:
        extract = HttpOperator(
            task_id="extract_weather",
            http_conn_id=HTTP_CONN_ID,
            endpoint="{{ params.openweather_endpoint }}",
            method="GET",
            data={
                "appid": Variable.get("WEATHER_API_KEY"),
                "lat": "{{ params.lat }}",
                "lon": "{{ params.lon }}",
                "dt": "{{ (data_interval_end.replace(hour=12, minute=0, second=0)).timestamp() | int }}",
            },
            response_filter=lambda r: r.text,
            log_response=True,
        )

        store_raw = PythonOperator(
            task_id="store_raw_to_gcs",
            python_callable=_store_raw_to_gcs,
            outlets=[WEATHER_RAW_ASSET],
        )

        extract >> store_raw

    return dag
