import pendulum
from airflow import DAG
from airflow.models import DagModel
from airflow.utils.session import provide_session
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from weather_pipeline.storage.db_control_table import get_bronze_files_to_transform_to_silver
from weather_pipeline.transformations.silver import run_silver_pipeline

def check_historic_data_status(**context):
    bronze_files = get_bronze_files_to_transform_to_silver()
    if bronze_files is not None:
        return "transforma_data_to_silver"
    return "all_done"

def transforma_data_to_silver(**context):
    run_silver_pipeline()

with DAG(
    dag_id="weather_transfromation_dag",
    default_args={
        "depends_on_past": False,
    },
    description="A DAG to ingest weather data from OpenWeatherMap API",
    schedule="0 3 * * *",
    max_active_runs=1,
    start_date=pendulum.datetime(2026, 12, 4, tz="Europe/Warsaw"),
    catchup=False,
) as dag:
    branch = BranchPythonOperator(
        task_id="branching",
        python_callable=check_historic_data_status,
    )
    
    transforma_data_to_silver = PythonOperator(
    task_id="transforma_data_to_silver",
    python_callable=transforma_data_to_silver,
    )
    
    all_done = EmptyOperator(
        task_id="all_done",
    )
    
    
    branch >> transforma_data_to_silver
    branch >> all_done 
    