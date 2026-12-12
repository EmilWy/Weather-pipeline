import pendulum
from airflow import DAG
from airflow.models import DagModel
from airflow.utils.session import provide_session
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from weather_pipeline.ingestion.ingest_data import (
    check_lacking_historical_data,
    ingest_data_from_api_to_bronze_every_2_h,
)

@provide_session
def pause_dag(session=None):
    dag_model = session.query(DagModel).filter(
        DagModel.dag_id == "weather_ingestion_dag"
    ).one()

    dag_model.is_paused = True
    session.commit()

     
def check_historic_data_status(**context):
    result = check_lacking_historical_data()
    if result:  
        context["ti"].xcom_push(key="missing_historical_data", value=result)
        return "fetch_weather_data_task"
    else:
        return "trigger_finish_load"

def fetch_weather_data(**context):
    missing_data = context["ti"].xcom_pull(
        task_ids="branching",
        key="missing_historical_data",
    )
    ingest_data_from_api_to_bronze_every_2_h(*missing_data)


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
    
    trigger_finish_load = EmptyOperator(
        task_id="trigger_finish_load",
    )
    
    pause_initial_dag = PythonOperator(
        task_id="pause_initial_dag",
        python_callable=pause_dag,
    )
    
    branch >> fetch_weather_data_task
    branch >> trigger_finish_load >> pause_initial_dag
