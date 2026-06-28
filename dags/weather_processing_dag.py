import json
import logging
import re
from datetime import datetime, timedelta
from itertools import chain

from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.sdk import DAG

from weather_ingestion_dag import CITIES, RAW_BUCKET, RAW_PREFIX, WEATHER_RAW_ASSET

log = logging.getLogger(__name__)

GCS_CONN_ID = "google_cloud_default"
PG_CONN_ID = "postgres_weather"
INGESTION_DAG_PREFIX = "weather_ingestion_dag_"


def _processed_path(city: str, ds: str) -> str:
    return f"transformed/{city.lower()}-{ds}-record.json"

def _kelvin_to_celsius(k: float) -> float:
    return round(k - 273.15, 2)

def _resolve_event(**context) -> dict:
    triggering = context["triggering_asset_events"]
    events = list(chain.from_iterable(triggering.values()))
    if not events:
        raise RuntimeError("No triggering asset events available")
    event = events[0]

    source_dag_id = event.source_dag_id or ""
    if not source_dag_id.startswith(INGESTION_DAG_PREFIX):
        raise ValueError(f"Unexpected source_dag_id: {source_dag_id!r}")
    city_lower = source_dag_id.removeprefix(INGESTION_DAG_PREFIX)
    city = next(
        (c for c in CITIES if c.lower() == city_lower),
        city_lower.title(),
    )

    # AF3 forbids ORM access from tasks, so parse ds straight out of the
    # source run_id (always contains the ISO date, e.g.
    # "scheduled__2026-06-26T00:00:00+00:00" → "2026-06-26").
    m = re.search(r"(\d{4}-\d{2}-\d{2})", event.source_run_id or "")
    if not m:
        raise RuntimeError(
            f"Could not derive ds from source_run_id={event.source_run_id!r}"
        )
    ds = m.group(1)

    object_path = f"raw/{city_lower}-{ds}-raw.json"
    log.info(
        "Resolved event city=%s ds=%s gs://%s/%s",
        city, ds, RAW_BUCKET, object_path,
    )
    return {
        "city": city,
        "gcs_bucket": RAW_BUCKET,
        "object_path": object_path,
        "ds": ds,
    }


def _transform(**context) -> dict:
    ti = context["ti"]
    event = ti.xcom_pull(task_ids="resolve_event")
    bucket = event["gcs_bucket"]
    processed_path = _processed_path(event["city"], event["ds"])
    gcs = GCSHook(gcp_conn_id=GCS_CONN_ID)

    raw = json.loads(
        gcs.download(bucket_name=bucket, object_name=event["object_path"])
    )
    head = raw["data"][0]
    record = {
        "city":       event["city"],
        "timestamp":  head["dt"],
        "lat":        raw["lat"],
        "lon":        raw["lon"],
        "temp":       _kelvin_to_celsius(head["temp"]),
        "humidity":   head["humidity"],
        "cloudiness": head["clouds"],
        "wind_speed": head["wind_speed"],
    }
    gcs.upload(
        bucket_name=bucket,
        object_name=processed_path,
        data=json.dumps(record),
        mime_type="application/json",
    )
    log.info("Wrote processed record: gs://%s/%s", bucket, processed_path)

    return {
        "record": record,
        "bucket": bucket,
        "processed_path": processed_path,
        "city": event["city"],
    }


def _quality_check(**context) -> dict:
    """Range checks against templated thresholds; raise on violation."""
    p = context["params"]
    ti = context["ti"]
    payload = ti.xcom_pull(task_ids="transform")
    record = payload["record"]
    rules = (
        ("temp",       p["temp_min"],       p["temp_max"]),
        ("humidity",   p["humidity_min"],   p["humidity_max"]),
        ("wind_speed", p["wind_speed_min"], p["wind_speed_max"]),
    )
    for col, lo, hi in rules:
        v = record.get(col)
        if v is None:
            raise ValueError(f"quality_check: {col} missing for {record.get('city')}")
        if not (lo <= v <= hi):
            raise ValueError(
                f"quality_check: {col}={v} out of range [{lo},{hi}] for {record.get('city')}"
            )
    log.info("Quality checks passed for %s", record.get("city"))
    return payload


with DAG(
    dag_id="weather_processing_dag",
    schedule=[WEATHER_RAW_ASSET],
    start_date=datetime(2026, 5, 1),
    catchup=False,
    max_active_runs=5,
    tags=["weather", "processing"],
    params={
        "temp_min":       Param(-80.0, type="number"),
        "temp_max":       Param(60.0,  type="number"),
        "humidity_min":   Param(0.0,   type="number"),
        "humidity_max":   Param(100.0, type="number"),
        "wind_speed_min": Param(0.0,   type="number"),
        "wind_speed_max": Param(80.0,  type="number"),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
    },
) as dag:
    resolve_event = PythonOperator(
        task_id="resolve_event",
        python_callable=_resolve_event,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=_transform,
    )

    quality_check = PythonOperator(
        task_id="quality_check",
        python_callable=_quality_check,
    )

    load_to_postgres = SQLExecuteQueryOperator(
        task_id="load_to_postgres",
        conn_id=PG_CONN_ID,
        sql="""
            INSERT INTO measures (
                city, timestamp, lat, lon, temp, humidity, cloudiness, wind_speed
            ) VALUES (
                '{{ ti.xcom_pull(task_ids='quality_check')['record']['city'] }}',
                to_timestamp({{ ti.xcom_pull(task_ids='quality_check')['record']['timestamp'] }}),
                {{ ti.xcom_pull(task_ids='quality_check')['record']['lat'] }},
                {{ ti.xcom_pull(task_ids='quality_check')['record']['lon'] }},
                {{ ti.xcom_pull(task_ids='quality_check')['record']['temp'] }},
                {{ ti.xcom_pull(task_ids='quality_check')['record']['humidity'] }},
                {{ ti.xcom_pull(task_ids='quality_check')['record']['cloudiness'] }},
                {{ ti.xcom_pull(task_ids='quality_check')['record']['wind_speed'] }}
            )
            ON CONFLICT (city, timestamp) DO NOTHING;
        """,
    )

    resolve_event >> transform >> quality_check >> load_to_postgres
