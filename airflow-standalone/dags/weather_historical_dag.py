import json
from datetime import datetime, timedelta
import logging
from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import HttpOperator
from airflow.models import Variable

CITIES = ["Lviv", "Kyiv", "Kharkiv", "Odesa", "Zhmerynka"]

def _process_weather(mapped_results):
    results = []

    for info in mapped_results:
        lat = info["lat"]
        lon = info["lon"]

        timestamp = info["data"][0]["dt"]
        temp = info["data"][0]["temp"]
        humidity = info["data"][0]["humidity"]
        clouds = info["data"][0]["clouds"]
        wind_speed = info["data"][0]["wind_speed"]

        results.append((
            timestamp, lat, lon, temp, humidity, clouds, wind_speed
        ))

    return results

def _city_dictionary(city: str):
    result = {
    "Lviv":      {"lat": 49.8397, "lon": 24.0297},
    "Kyiv":      {"lat": 50.4501, "lon": 30.5234},
    "Kharkiv":   {"lat": 49.9935, "lon": 36.2304},
    "Odesa":     {"lat": 46.4825, "lon": 30.7233},
    "Zhmerynka": {"lat": 49.0376, "lon": 28.1134}
    }
    return result.get(city)


@dag(dag_id="weather_historical_dag",
    schedule="@daily",
    start_date=datetime.now() - timedelta(days=10),
    catchup=True)
def weather_historical_dag():

    db_create = SQLExecuteQueryOperator(
        task_id="create_table_sqlite",
        conn_id="sqlite_weather",
        sql="""CREATE TABLE IF NOT EXISTS measures_historical (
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
        endpoint="data/3.0/onecall/timemachine",
        request_params={"appid": Variable.get("WEATHER_API_KEY"),
                        "dt": "{{ (logical_date.replace(hour=12, minute=0, second=0)).timestamp() | int }}"
                        }
                       | _city_dictionary("Lviv"))


    extract_data = HttpOperator.partial(
        task_id="extract_data",
        http_conn_id="http_weather",
        endpoint="data/3.0/onecall/timemachine",
        method="GET",
        response_filter=lambda x: json.loads(x.text),
        log_response=True
    ).expand(
    data=[
        {
            "appid": Variable.get("WEATHER_API_KEY"),
            "dt": "{{ (logical_date.replace(hour=12, minute=0, second=0)).timestamp() | int }}"
        } | _city_dictionary(city)
        for city in CITIES
    ]
)
    process_data = PythonOperator(
        task_id="process_data",
        python_callable=_process_weather,
        op_args=[extract_data.output])

    inject_data = SQLExecuteQueryOperator(
        task_id="inject_data",
        conn_id="sqlite_weather",
        sql="""
        INSERT INTO measures_historical (
            timestamp, lat, lon, temp, humidity, cloudiness, wind_speed
        )
        VALUES
        {% for row in ti.xcom_pull(task_ids='process_data') %}
            ({{ row[0] }},
             {{ row[1] }},
             {{ row[2] }},
             {{ row[3] }},
             {{ row[4] }},
             {{ row[5] }},
             {{ row[6] }}){% if not loop.last %},{% endif %}
        {% endfor %}
        ;
        """,
    )

    db_create >> check_api >> extract_data >> process_data >> inject_data

weather_historical_dag()

