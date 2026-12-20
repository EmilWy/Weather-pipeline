from airflow.operators.trigger_dagrun import TriggerDagRunOperator
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from weather_pipeline.ingestion.ingest_data_v1 import (
    check_lacking_historical_data,
    ingest_data_from_api_to_bronze_every_2_h,
)
     
def check_historic_data_status(**context):
    result = check_lacking_historical_data()
    if result:  
    #    context["ti"].xcom_push(key="missing_historical_data", value=result)
        return "fetch_weather_data_task"
    else:
        return "no_new_data_sit_back"

def fetch_weather_data(**context):
    #_, year, month, day = context["ti"].xcom_pull(
    #    task_ids="branching",
    #    key="missing_historical_data",
    #)
    ingest_data_from_api_to_bronze_every_2_h()


with DAG(
    dag_id="weather_ingestion_dag",
    default_args={
        "depends_on_past": False,
    },
    description="A DAG to ingest weather data from OpenWeatherMap API",
    schedule="0 */2 * * *",
    max_active_runs=1,
    start_date=pendulum.datetime(2026, 12, 4, tz="Europe/Warsaw"),
    catchup=False, # dont catchup, as problem may be from API rate limits, so try within next 2 hours
) as dag:
    branch = BranchPythonOperator(
        task_id="branching",
        python_callable=check_historic_data_status,
    )
    
    fetch_weather_data_task = PythonOperator(
    task_id="fetch_weather_data_task",
    python_callable=fetch_weather_data,
    )
    
    no_new_data_sit_back = EmptyOperator(
        task_id="no_new_data_sit_back",
    )
    
    trigger_silver_gold = TriggerDagRunOperator(
        task_id="trigger_silver_gold",
        trigger_dag_id="weather_transfromation_dag",
        wait_for_completion=False,
    )
    
    branch >> fetch_weather_data_task >> trigger_silver_gold
    branch >>  no_new_data_sit_back
