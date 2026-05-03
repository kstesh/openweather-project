import json
import logging
from datetime import datetime, timedelta
from airflow.decorators import dag
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import HttpOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.empty import EmptyOperator

CITIES = ["Lviv", "Kyiv", "Kharkiv", "Odesa", "Zhmerynka"]
WIND_THRESHOLD = 5.0  # m/s — anything above triggers the alert path

def _process_weather(ti):
    group_id = ti.task_id.rsplit(".", 1)[0]
    info = ti.xcom_pull(task_ids=f"{group_id}.extract_data")
    lat = info["lat"]
    lon = info["lon"]
    timestamp = info["data"][0]["dt"]
    temp = info["data"][0]["temp"]
    humidity = info["data"][0]["humidity"]
    clouds = info["data"][0]["clouds"]
    wind_speed = info["data"][0]["wind_speed"]
    return timestamp, lat, lon, temp, humidity, clouds, wind_speed

def _branch_on_wind(ti):
    group_id = ti.task_id.rsplit(".", 1)[0]
    row = ti.xcom_pull(task_ids=f"{group_id}.process_data")
    wind_speed = row[6]
    if wind_speed > WIND_THRESHOLD:
        return f"{group_id}.alert_high_wind"
    return f"{group_id}.continue"

def _alert_high_wind(ti):
    group_id = ti.task_id.rsplit(".", 1)[0]
    row = ti.xcom_pull(task_ids=f"{group_id}.process_data")
    logging.warning(
        "HIGH WIND ALERT [%s]: wind_speed=%s m/s (threshold=%s) at ts=%s",
        group_id, row[6], WIND_THRESHOLD, row[0],
    )

def _city_dictionary(city: str):
    result = {
    "Lviv":      {"lat": 49.8397, "lon": 24.0297},
    "Kyiv":      {"lat": 50.4501, "lon": 30.5234},
    "Kharkiv":   {"lat": 49.9935, "lon": 36.2304},
    "Odesa":     {"lat": 46.4825, "lon": 30.7233},
    "Zhmerynka": {"lat": 49.0376, "lon": 28.1134}
    }
    return result.get(city)


@dag(dag_id="weather_processor_dag",
    schedule="@daily",
    start_date=datetime(2026, 5, 1),
    catchup=True,
    default_args={
        # DDL race-safety: parallel runs may all try CREATE TABLE; one wins,
        # the rest retry once and find it via IF NOT EXISTS.
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
    })
def weather_dag():
    db_create = SQLExecuteQueryOperator(
        task_id="create_table_postgres",
        conn_id="postgres_weather",
        sql="""CREATE TABLE IF NOT EXISTS measures (
                timestamp  TIMESTAMPTZ,
                lat        DOUBLE PRECISION,
                lon        DOUBLE PRECISION,
                temp       DOUBLE PRECISION,
                humidity   DOUBLE PRECISION,
                cloudiness DOUBLE PRECISION,
                wind_speed DOUBLE PRECISION
            );""",
    )

    check_api = HttpSensor(
        task_id="check_api",
        http_conn_id="http_weather",
        retries=5,
        retry_delay=timedelta(minutes=1),
        request_params={"appid": Variable.get("WEATHER_API_KEY"),
                        "dt": "{{ (logical_date.replace(hour=12, minute=0, second=0)).timestamp() | int }}"
                        }
                       | _city_dictionary("Lviv"),
        endpoint="data/3.0/onecall/timemachine")

    for city in CITIES:
        group_id = city.lower()
        with TaskGroup(group_id=group_id) as city_group:
            extract_data = HttpOperator(
                task_id="extract_data",
                http_conn_id="http_weather",
                endpoint="data/3.0/onecall/timemachine",
                retries=5,
                retry_delay=timedelta(minutes=1),
                data={"appid": Variable.get("WEATHER_API_KEY"),
                      "dt": "{{ (logical_date.replace(hour=12, minute=0, second=0)).timestamp() | int }}"
                      } | _city_dictionary(city),
                method="GET",
                response_filter=lambda x: json.loads(x.text),
                log_response=True,
            )

            process_data = PythonOperator(
                task_id="process_data",
                python_callable=_process_weather,
            )

            branch_wind = BranchPythonOperator(
                task_id="branch_wind",
                python_callable=_branch_on_wind,
            )

            alert_high_wind = PythonOperator(
                task_id="alert_high_wind",
                python_callable=_alert_high_wind,
            )

            continue_task = EmptyOperator(task_id="continue")

            inject_data = SQLExecuteQueryOperator(
                task_id="inject_data",
                conn_id="postgres_weather",
                retries=3,
                retry_delay=timedelta(seconds=30),
                trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
                sql=f"""
                    INSERT INTO measures (  timestamp,
                                            lat,
                                            lon,
                                            temp,
                                            humidity,
                                            cloudiness,
                                            wind_speed) VALUES
                    (to_timestamp({{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[0] }}}}),
                     {{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[1] }}}},
                     {{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[2] }}}},
                     {{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[3] }}}},
                     {{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[4] }}}},
                     {{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[5] }}}},
                     {{{{ ti.xcom_pull(task_ids='{group_id}.process_data')[6] }}}});
                """,
            )

            extract_data >> process_data >> branch_wind >> [alert_high_wind, continue_task] >> inject_data

        db_create >> check_api >> city_group

weather_dag()
