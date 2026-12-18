from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="weather_aqi_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["weather-aqi"],
) as dag:
    extract_weather = BashOperator(
        task_id="extract_weather",
        bash_command="python /opt/airflow/ingestion/load_weather.py --past-days 3",
    )
    extract_air_quality = BashOperator(
        task_id="extract_air_quality",
        bash_command="python /opt/airflow/ingestion/load_air_quality.py --past-days 3",
    )