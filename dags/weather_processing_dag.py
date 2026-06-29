import json
import logging
import re
from datetime import datetime, timedelta, timezone
from itertools import chain

from airflow.exceptions import AirflowSkipException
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

def _validated_path(city: str, ds: str) -> str:
    return f"validated/{city.lower()}-{ds}-record.json"

def _rejected_path(city: str, ds: str) -> str:
    return f"rejected/{city.lower()}-{ds}-record.json"

def _kelvin_to_celsius(k: float) -> float:
    return round(k - 273.15, 2)


# Schema declaration used by the schema/null portion of the quality check.
EXPECTED_SCHEMA: dict[str, type | tuple[type, ...]] = {
    "city":       str,
    "timestamp":  (int, float),
    "lat":        (int, float),
    "lon":        (int, float),
    "temp":       (int, float),
    "humidity":   (int, float),
    "cloudiness": (int, float),
    "wind_speed": (int, float),
}

# Freshness window: record's reported timestamp must be within N days of `ds`.
FRESHNESS_WINDOW_DAYS = 10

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

    if gcs.exists(bucket_name=bucket, object_name=processed_path):
        log.info("transform: reusing gs://%s/%s", bucket, processed_path)
        record = json.loads(
            gcs.download(bucket_name=bucket, object_name=processed_path)
        )
    else:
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
    """Schema / null / value-range / freshness checks; quarantine on failure.

    All failures are collected (not fail-fast). On any failure the record is
    written to ``gs://<bucket>/rejected/...`` together with the list of
    reasons, then the task raises ``AirflowSkipException`` — the DagRun
    finishes as skipped (not failed) and ``load_to_postgres`` is skipped too.

    Resume: a prior validated or rejected copy short-circuits the checks.
    """
    p = context["params"]
    ti = context["ti"]
    payload = ti.xcom_pull(task_ids="transform")
    event   = ti.xcom_pull(task_ids="resolve_event")
    bucket  = payload["bucket"]
    validated_path = _validated_path(event["city"], event["ds"])
    rejected_path  = _rejected_path(event["city"], event["ds"])
    gcs = GCSHook(gcp_conn_id=GCS_CONN_ID)

    if gcs.exists(bucket_name=bucket, object_name=validated_path):
        log.info("quality_check: reusing gs://%s/%s", bucket, validated_path)
        record = json.loads(
            gcs.download(bucket_name=bucket, object_name=validated_path)
        )
        return {"record": record, "bucket": bucket, "validated_path": validated_path}

    if gcs.exists(bucket_name=bucket, object_name=rejected_path):
        log.warning(
            "quality_check: previously rejected, skipping. See gs://%s/%s",
            bucket, rejected_path,
        )
        raise AirflowSkipException(
            f"Record previously rejected; see gs://{bucket}/{rejected_path}"
        )

    # Source the record from the previous step's external store, not from XCom.
    record = json.loads(
        gcs.download(bucket_name=bucket, object_name=payload["processed_path"])
    )
    city = record.get("city")
    failures: list[str] = []

    # Schema + null check
    for col, expected in EXPECTED_SCHEMA.items():
        if col not in record:
            failures.append(f"schema: missing key '{col}'")
            continue
        v = record[col]
        if v is None:
            failures.append(f"null: '{col}' is None")
            continue
        if not isinstance(v, expected):
            failures.append(
                f"schema: '{col}' expected {expected}, got {type(v).__name__}={v!r}"
            )

    # Value-range checks (only meaningful if the column passed schema/null)
    range_rules = (
        ("temp",       p["temp_min"],       p["temp_max"]),
        ("humidity",   p["humidity_min"],   p["humidity_max"]),
        ("wind_speed", p["wind_speed_min"], p["wind_speed_max"]),
    )
    for col, lo, hi in range_rules:
        v = record.get(col)
        if isinstance(v, (int, float)) and not (lo <= v <= hi):
            failures.append(f"range: {col}={v} out of [{lo},{hi}]")

    # Freshness check
    ts = record.get("timestamp")
    if isinstance(ts, (int, float)):
        try:
            ds_date = datetime.strptime(event["ds"], "%Y-%m-%d").date()
            record_date = datetime.fromtimestamp(ts, tz=timezone.utc).date()
            delta_days = abs((record_date - ds_date).days)
            if delta_days > FRESHNESS_WINDOW_DAYS:
                failures.append(
                    f"freshness: record date {record_date} is {delta_days}d from "
                    f"ds={ds_date} (window={FRESHNESS_WINDOW_DAYS}d)"
                )
        except (ValueError, OSError, OverflowError) as exc:
            failures.append(f"freshness: could not parse timestamp ({exc})")

    if failures:
        gcs.upload(
            bucket_name=bucket,
            object_name=rejected_path,
            data=json.dumps(
                {
                    "record": record,
                    "city": city,
                    "ds": event["ds"],
                    "failures": failures,
                }
            ),
            mime_type="application/json",
        )
        log.warning(
            "Quality checks FAILED for %s; quarantined to gs://%s/%s; reasons=%s",
            city, bucket, rejected_path, failures,
        )
        raise AirflowSkipException(
            f"{len(failures)} quality check(s) failed; record quarantined"
        )

    gcs.upload(
        bucket_name=bucket,
        object_name=validated_path,
        data=json.dumps(record),
        mime_type="application/json",
    )
    log.info(
        "Quality checks passed for %s; wrote gs://%s/%s",
        city, bucket, validated_path,
    )
    return {"record": record, "bucket": bucket, "validated_path": validated_path}


def _read_validated(**context) -> dict:
    ti = context["ti"]
    qc = ti.xcom_pull(task_ids="quality_check")
    bucket = qc["bucket"]
    validated_path = qc["validated_path"]
    gcs = GCSHook(gcp_conn_id=GCS_CONN_ID)
    return json.loads(
        gcs.download(bucket_name=bucket, object_name=validated_path)
    )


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

    read_validated = PythonOperator(
        task_id="read_validated",
        python_callable=_read_validated,
    )

    load_to_postgres = SQLExecuteQueryOperator(
        task_id="load_to_postgres",
        conn_id=PG_CONN_ID,
        sql="""
            INSERT INTO measures (
                city, timestamp, lat, lon, temp, humidity, cloudiness, wind_speed
            ) VALUES (
                '{{ ti.xcom_pull(task_ids='read_validated')['city'] }}',
                to_timestamp({{ ti.xcom_pull(task_ids='read_validated')['timestamp'] }}),
                {{ ti.xcom_pull(task_ids='read_validated')['lat'] }},
                {{ ti.xcom_pull(task_ids='read_validated')['lon'] }},
                {{ ti.xcom_pull(task_ids='read_validated')['temp'] }},
                {{ ti.xcom_pull(task_ids='read_validated')['humidity'] }},
                {{ ti.xcom_pull(task_ids='read_validated')['cloudiness'] }},
                {{ ti.xcom_pull(task_ids='read_validated')['wind_speed'] }}
            )
            ON CONFLICT (city, timestamp) DO NOTHING;
        """,
    )

    resolve_event >> transform >> quality_check >> read_validated >> load_to_postgres
