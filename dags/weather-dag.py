from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook


LOCATION_DATA = {
    "Lviv": (49.8397, 24.0297),
    "Kyiv": (50.4501, 30.5234),
    "Kharkiv": (49.9935, 36.2304),
    "Odesa": (46.4825, 30.7233),
    "Zhmerynka": (49.0391, 28.1086),
}

RETRAIN_POLICY = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

WIND_SPEED_THRESH = float(Variable.get("WIND_SPEED_THRESHOLD_MPS", default_var=5.0))


def transform_weather_data(city_key, ti, **context):
    """Refines raw API data into a structured format."""
    raw_payload = ti.xcom_pull(task_ids=f"group_{city_key}.extract")
    observations = raw_payload.get("data", [{}])[0]

    return {
        "timestamp": datetime.fromtimestamp(observations.get("dt")).isoformat(),
        "temp": observations.get("temp"),
        "humidity": observations.get("humidity"),
        "clouds": observations.get("clouds"),
        "wind_speed": observations.get("wind_speed"),
        "city": city_key,
    }


def branch_workflow(city_key, ti, **_):
    """Branches based on whether wind speeds exceed safety limits."""
    refined_data = ti.xcom_pull(task_ids=f"group_{city_key}.transform")
    if refined_data["wind_speed"] > WIND_SPEED_THRESH:
        return f"group_{city_key}.wind_alert"
    return f"group_{city_key}.db_upload"


def load_weather_data(city_key, ti, **_):
    """Database insertion via PostgresHook."""
    final_record = ti.xcom_pull(task_ids=f"group_{city_key}.transform")
    db_hook = PostgresHook(postgres_conn_id="airflow_db")
    db_hook.run(
        """
        INSERT INTO weather_measures (timestamp, temp, humidity, clouds, wind_speed, city)
        VALUES (%(timestamp)s, %(temp)s, %(humidity)s, %(clouds)s, %(wind_speed)s, %(city)s)
        """,
        parameters=final_record
    )


def send_alert(city_key, ti, **_):
    """Notifications for high-velocity wind events."""
    metrics = ti.xcom_pull(task_ids=f"group_{city_key}.transform")
    print(f"ALERT NOTIFICATION: {city_key} wind speed is {metrics['wind_speed']} m/s.")


with DAG(
        dag_id="weather_data_pipeline",
        start_date=datetime(2026, 4, 17),
        schedule="@daily",
        catchup=False,
        tags=["weather", "weather_analytics"],
        default_args=RETRAIN_POLICY,
        render_template_as_native_obj=True,
) as dag:
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="airflow_db",
        sql="""
            CREATE TABLE IF NOT EXISTS weather_measures (
                timestamp  TIMESTAMP,
                temp FLOAT,
                humidity FLOAT,
                clouds FLOAT,
                wind_speed FLOAT,
                city TEXT
            );
        """,
    )

    check_api = HttpSensor(
        task_id="check_api",
        http_conn_id="weather_conn_http",
        endpoint="data/3.0/onecall/timemachine",
        request_params={
            "appid": "{{ var.value.WEATHER_API_KEY }}",
            "lat": LOCATION_DATA["Lviv"][0],
            "lon": LOCATION_DATA["Lviv"][1],
            "dt": "{{ data_interval_start.int_timestamp }}",
        },
    )

    city_groups = []
    for city, (lat, lon) in LOCATION_DATA.items():
        with TaskGroup(group_id=f"group_{city}") as city_tg:
            extract_task = HttpOperator(
                task_id="extract",
                http_conn_id="weather_conn_http",
                endpoint="data/3.0/onecall/timemachine",
                method="GET",
                data={
                    "appid": "{{ var.value.WEATHER_API_KEY }}",
                    "lat": lat,
                    "lon": lon,
                    "dt": "{{ data_interval_start.int_timestamp }}",
                },
                response_filter=lambda response: response.json(),
            )

            transform_task = PythonOperator(
                task_id="transform",
                python_callable=transform_weather_data,
                op_kwargs={"city_key": city},
            )

            branch_task = BranchPythonOperator(
                task_id="check_conditions",
                python_callable=branch_workflow,
                op_kwargs={"city_key": city},
            )

            normal_load = PythonOperator(
                task_id="db_upload",
                python_callable=load_weather_data,
                op_kwargs={"city_key": city},
            )

            wind_alert = PythonOperator(
                task_id="wind_alert",
                python_callable=send_alert,
                op_kwargs={"city_key": city},
            )

            alert_load = PythonOperator(
                task_id="alert_upload",
                python_callable=load_weather_data,
                op_kwargs={"city_key": city},
            )

            extract_task >> transform_task >> branch_task
            branch_task >> [normal_load, wind_alert]
            wind_alert >> alert_load

        city_groups.append(city_tg)

    create_table >> check_api >> city_groups