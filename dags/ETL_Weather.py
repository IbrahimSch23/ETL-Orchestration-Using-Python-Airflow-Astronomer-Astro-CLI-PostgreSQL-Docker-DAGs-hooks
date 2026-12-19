from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

LATITUDE = 48.8534
LONGITUDE = 2.3488

POSTGRES_CONN_ID = "postgres_default"
API_CONN_ID = "open_meteo_api"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 12, 18, tzinfo=timezone.utc),
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
) as dag:

    @task()
    def extract_weather_data():
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method="GET")
        endpoint = (
            f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"
        )
        response = http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        raise Exception(f"cant get data: {response.status_code}")

    @task()
    def transform_weather_data(weather_data):
        current_weather = weather_data["current_weather"]
        return {
            "latitude": float(LATITUDE),
            "longitude": float(LONGITUDE),
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"],
        }

    @task()
    def load_weather_data(transformed_data):
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS weather_data (
                    latitude FLOAT,
                    longitude FLOAT,
                    temperature FLOAT,
                    windspeed FLOAT,
                    winddirection FLOAT,
                    weathercode INT,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
            cursor.execute(
                """
                INSERT INTO weather_data (
                    latitude,
                    longitude,
                    temperature,
                    windspeed,
                    winddirection,
                    weathercode
                )
                VALUES (%s, %s, %s, %s, %s, %s);
                """,
                (
                    transformed_data["latitude"],
                    transformed_data["longitude"],
                    transformed_data["temperature"],
                    transformed_data["windspeed"],
                    transformed_data["winddirection"],
                    transformed_data["weathercode"],
                ),
            )
            conn.commit()
        finally:
            cursor.close()
            conn.close()

    raw_weather_data = extract_weather_data()
    transformed = transform_weather_data(raw_weather_data)
    load_weather_data(transformed)