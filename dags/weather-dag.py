from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor


LOCATION_DATA = {
    "Lviv": (49.8397, 24.0297),
    "Kyiv": (50.4501, 30.5234),
    "Kharkiv": (49.9935, 36.2304),
    "Odesa": (46.4825, 30.7233),
    "Zhmerynka": (49.0391, 28.1086),
}
CITY_LIST = list(LOCATION_DATA.keys())


def build_request_payload(logical_date, **context):
    """Generates the parameter list for dynamic task mapping."""
    key = Variable.get("WEATHER_API_KEY")
    dt = int(logical_date.timestamp())

    return [
        {"appid": key, "lat": coords[0], "lon": coords[1], "dt": dt}
        for coords in LOCATION_DATA.values()
    ]


def transform_weather_data(ti, **context):
    """Parses raw JSON from XCom and formats it for database insertion."""
    raw_payload = ti.xcom_pull(task_ids="extract_data", map_indexes=ti.map_index)
    location = CITY_LIST[ti.map_index]
    observations = raw_payload.get("data", [{}])[0]

    return (
        observations.get("dt"),
        observations.get("temp"),
        observations.get("humidity"),
        observations.get("clouds"),
        observations.get("wind_speed"),
        location
    )


with DAG(
        dag_id="weather_data_pipeline",
        start_date=datetime(2026, 4, 17),
        schedule="@daily",
        catchup=False,
        tags=["weather", "meteorology"],
) as dag:
    init_db = SQLExecuteQueryOperator(
        task_id="initialize_sqlite",
        conn_id="weather_conn",
        sql="""
            CREATE TABLE IF NOT EXISTS measures (
                timestamp DATETIME,
                temp REAL,
                humidity REAL,
                clouds REAL,
                wind_speed REAL,
                city TEXT
            );
        """,
    )

    check_api = HttpSensor(
        task_id="check_api",
        http_conn_id="weather_conn_http",
        endpoint="data/3.0/onecall/timemachine",
        request_params={
            "appid": Variable.get("WEATHER_API_KEY"),
            "lat": LOCATION_DATA["Lviv"][0],
            "lon": LOCATION_DATA["Lviv"][1],
            "dt": "{{ data_interval_start.int_timestamp }}",
        },
    )

    fetch_params = PythonOperator(
        task_id="fetch_params",
        python_callable=build_request_payload,
    )

    extract_data = HttpOperator.partial(
        task_id="extract_data",
        http_conn_id="weather_conn_http",
        endpoint="data/3.0/onecall/timemachine",
        method="GET",
        response_filter=lambda response: response.json(),
        log_response=True,
    ).expand(data=fetch_params.output)

    process_data = PythonOperator.partial(
        task_id="process_data",
        python_callable=transform_weather_data,
    ).expand(op_kwargs=fetch_params.output)

    inject_data = SQLExecuteQueryOperator.partial(
        task_id="inject_data",
        conn_id="weather_conn",
        sql="""
            INSERT INTO measures (timestamp, temp, humidity, clouds, wind_speed, city)
            VALUES (?, ?, ?, ?, ?, ?)
        """,
    ).expand(parameters=process_data.output)

    init_db >> check_api >> fetch_params >> extract_data >> process_data >> inject_data
