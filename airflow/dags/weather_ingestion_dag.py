import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from pathlib import Path
from weather_pipeline.ingestion.initial_load import ingest_year
from weather_pipeline.storage.bronze import process_historical_year

CITIES_CSV_PATH = "files_config/cities.csv"
START_YEAR = 2001
END_YEAR = 2025

def ingest_data():
    for year in range(START_YEAR, END_YEAR + 1):
        RESPONSE_DIR = Path(f"data/open_meteo/historical/year={year}")
        RESPONDE_FILE = RESPONSE_DIR / "response.json.gz"
        WRONG_FILE = RESPONSE_DIR / "response.json.gz.tmp"
        
        BRONZE_DIR = Path(f"data/bronze/initial_load/year={year}")
        
        if not BRONZE_DIR.exists():
            ingest_year(year)
            if WRONG_FILE.exists():
                WRONG_FILE.unlink()
                ingest_year(year) # retry ingestion if tmp file exists
                return
            elif RESPONDE_FILE.exists():
                process_historical_year(year)
                print(f"Data for year {year} ingested successfully.")
                return
        else:
            continue  # Skip ingestion if the bronze directory already exists
        
    print("Initial load completed for all years.")
            

with DAG(
    dag_id="weather_ingestion_dag",
    default_args={
        "depends_on_past": False,
    },
    description="A DAG to ingest weather data from OpenWeatherMap API",
    schedule="0 */2 * * *", # every 2 hours
    start_date=pendulum.datetime(2026, 12, 4, tz="Europe/Warsaw"),
    catchup=False, # dont catchup, as problem may be from API rate limits, so try within next 2 hours
) as dag:
    
    # Task to fetch weather data
    fetch_weather_data = PythonOperator(
        task_id="fetch_weather_data",
        python_callable=ingest_data,
    )
    fetch_weather_data