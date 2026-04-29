import json
from datetime import datetime, timedelta
import logging
from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import HttpOperator
from airflow.models import Variable

def _process_weather(ti):
    info = ti.xcom_pull("extract_data")
    lat = info["lat"]
    lon = info["lon"]
    timestamp = info["current"]["dt"]
    temp = info["current"]["temp"]
    humidity = info["current"]["humidity"]
    clouds = info["current"]["clouds"]
    wind_speed = info["current"]["wind_speed"]
    return timestamp, lat, lon, temp, humidity, clouds, wind_speed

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
    start_date=datetime.now() - timedelta(days=2),
    catchup=True)
def weather_dag():
    db_create = SQLExecuteQueryOperator(
        task_id="create_table_sqlite",
        conn_id="sqlite_weather",
        sql="""CREATE TABLE IF NOT EXISTS measures (
                timestamp  TIMESTAMP,
                lat        FLOAT,
                lon        FLOAT,
                temp       FLOAT,
                humidity   FLOAT,
                cloudiness FLOAT,
                wind_speed FLOAT
            );""",
    )

    check_api = HttpSensor(
        task_id="check_api",
        http_conn_id="http_weather",
        endpoint="data/3.0/onecall",
        request_params={"appid": Variable.get("WEATHER_API_KEY")}
                       | _city_dictionary("Lviv"))

    extract_data = HttpOperator(
        task_id="extract_data",
        http_conn_id="http_weather",
        endpoint="data/3.0/onecall",
        data=   {"appid": Variable.get("WEATHER_API_KEY")}
                | _city_dictionary("Lviv"),
        method="GET",
        response_filter=lambda x: json.loads(x.text),
        log_response=True
    )
    process_data = PythonOperator(
        task_id="process_data",
        python_callable=_process_weather)

    inject_data = SQLExecuteQueryOperator(
        task_id="inject_data",
        conn_id="sqlite_weather",
        sql="""
            INSERT INTO measures (  timestamp, 
                                    lat,
                                    lon,
                                    temp,
                                    humidity,
                                    cloudiness,
                                    wind_speed) VALUES
            ({{ti.xcom_pull(task_ids='process_data')[0]}},
             {{ti.xcom_pull(task_ids='process_data')[1]}},
             {{ti.xcom_pull(task_ids='process_data')[2]}},
             {{ti.xcom_pull(task_ids='process_data')[3]}},
             {{ti.xcom_pull(task_ids='process_data')[4]}},
             {{ti.xcom_pull(task_ids='process_data')[5]}},
             {{ti.xcom_pull(task_ids='process_data')[6]}});
            """,
    )

    db_create >> check_api >> extract_data >> process_data >> inject_data

weather_dag()

