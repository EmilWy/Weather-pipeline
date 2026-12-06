import pendulum
from airflow import DAG
from airflow.models import DagModel
from airflow.utils.session import provide_session
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from pathlib import Path
from weather_pipeline.ingestion.initial_load import ingest_year
from weather_pipeline.storage.bronze import process_historical_year

CITIES_CSV_PATH = "files_config/cities.csv"
START_YEAR = 2001
END_YEAR = pendulum.now("Europe/Warsaw").year - 1
CURRENT_YEAR = pendulum.now("Europe/Warsaw").year

@provide_session
def pause_dag(session=None):
    dag_model = session.query(DagModel).filter(
        DagModel.dag_id == "weather_ingestion_dag"
    ).one()

    dag_model.is_paused = True
    session.commit()

def ingest_data():
    for year in range(START_YEAR, END_YEAR + 1):
        RESPONSE_DIR = Path(f"data/open_meteo/historical/year={year}")
        RESPONDE_FILE = RESPONSE_DIR / "response.json.gz"
        WRONG_FILE = RESPONSE_DIR / "response.json.gz.tmp"
        
        BRONZE_DIR = Path(f"data/bronze/initial_load/year={year}")
        
        if RESPONSE_DIR.exists() and BRONZE_DIR.exists():
            continue
        else:
            if not RESPONSE_DIR.exists():
                ingest_year(year)
            if WRONG_FILE.exists():
                RESPONSE_DIR.unlink(missing_ok=True)
            elif RESPONDE_FILE.exists():
                process_historical_year(year)
            return
    print(f"Initial load completed for all years {START_YEAR} - {END_YEAR}. DAG pausing...")
    return
     
def check_load_status():
    for year in range(START_YEAR, END_YEAR + 1):
        BRONZE_DIR = Path(f"data/bronze/initial_load/year={year}")
        if not BRONZE_DIR.exists():
            return "fetch_weather_data"
    return "trigger_finish_load"
        

with DAG(
    dag_id="weather_ingestion_dag",
    default_args={
        "depends_on_past": False,
    },
    description="A DAG to ingest weather data from OpenWeatherMap API",
    schedule="0 */2 * * *", # every 2 hours
    max_active_runs=1,
    start_date=pendulum.datetime(2026, 12, 4, tz="Europe/Warsaw"),
    catchup=False, # dont catchup, as problem may be from API rate limits, so try within next 2 hours
) as dag:
    branch = BranchPythonOperator(
        task_id="branching",
        python_callable=check_load_status,
    )
    
    # Task to fetch weather data
    fetch_weather_data = PythonOperator(
        task_id="fetch_weather_data",
        python_callable=ingest_data,
    )
    
    trigger_finish_load = EmptyOperator(
        task_id="trigger_finish_load",
    )
    
    pause_initial_dag = PythonOperator(
        task_id="pause_initial_dag",
        python_callable=pause_dag,
    )
    
    branch >> fetch_weather_data
    
    branch >> trigger_finish_load >> pause_initial_dag
