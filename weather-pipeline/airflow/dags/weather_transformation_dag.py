import pendulum
import time
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from weather_pipeline.storage.db_control_table import get_bronze_files_to_transform_to_silver
from weather_pipeline.transformations.silver_pipeline import run_silver_pipeline
from weather_pipeline.gold.gold_pipeline import run_gold_pipeline


def check_historic_data_status(**context):
    bronze_files = get_bronze_files_to_transform_to_silver()
    # print(bronze_files)
    if bronze_files is not None:
        return "transforma_bronze_to_silver_then_gold"
    return "transforma_whole_silver_to_gold"

def transforma_bronze_to_silver_then_gold(**context):
    run_silver_pipeline()
    time.sleep(10)
    run_gold_pipeline()

def transforma_whole_silver_to_gold(**context):
    run_gold_pipeline()

with DAG(
    dag_id="weather_transfromation_dag",
    default_args={
        "depends_on_past": False,
    },
    description="A DAG to ingest weather data from OpenWeatherMap API",
    schedule="0 1 * * *",
    max_active_runs=1,
    start_date=pendulum.datetime(2026, 12, 4, tz="Europe/Warsaw"),
    catchup=False,
) as dag:
    branch = BranchPythonOperator(
        task_id="branching",
        python_callable=check_historic_data_status,
    )
    
    transforma_bronze_to_silver_then_gold = PythonOperator(
        task_id="transforma_bronze_to_silver_then_gold",
        python_callable=transforma_bronze_to_silver_then_gold,
    )
    
    transforma_whole_silver_to_gold = PythonOperator(
        task_id="transforma_whole_silver_to_gold",
        python_callable=transforma_whole_silver_to_gold,
    )
    
    all_done = EmptyOperator(
        task_id="all_done",
    )
    
    branch >> transforma_bronze_to_silver_then_gold
    branch >> transforma_whole_silver_to_gold >> all_done 
    