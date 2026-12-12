from weather_pipeline.ingestion.weather_api import fetch_historical_weather, save_historical_weather_to_file
from weather_pipeline.files_config.files_locations import CITIES_CSV_PATH, BRONZE_LOCATION
from weather_pipeline.utility.get_cities import load_cities_from_csv
from weather_pipeline.ingestion.bronze import load_historical_data, transform_historical_data, save_bronze_table
from weather_pipeline.files_config.dates import (
    START_YEAR,
    END_OF_HISTORICAL_YEAR,
    END_OF_HISTORICAL_MONTH,
    END_OF_HISTORICAL_DAY
)

# 2001 -> 2026.12.01 (curr - 7 days)
# 2001, 2002, 2003, ..., 2025 ((curr-7days).year-1)
# 2026.01, 2026.02, ..., 2026.11 ((curr-7days).month-1)
# 2026.12.01, ... -> turn on daily update from historical

def check_lacking_historical_data()->tuple[int, int | None, int | None]:
    bronze_dir_base = BRONZE_LOCATION['Path']
    
    for year in range(START_YEAR, END_OF_HISTORICAL_YEAR):
        bronze_dir = bronze_dir_base / f'year={year}'
        if not bronze_dir.exists():
            print(f"We lack year {year}")
            return (year, None, None)
            
    for month in range(1, END_OF_HISTORICAL_MONTH):
        bronze_dir = bronze_dir_base / f'year={END_OF_HISTORICAL_YEAR}/month={month}'
        if not bronze_dir.exists():
            print(f"We lack month {END_OF_HISTORICAL_YEAR}-{month}")
            return (END_OF_HISTORICAL_YEAR, month, None)
            
    for day in range(1, END_OF_HISTORICAL_DAY):
        bronze_dir = bronze_dir_base / f'year={END_OF_HISTORICAL_YEAR}/month={END_OF_HISTORICAL_MONTH}/day={day}'
        if not bronze_dir.exists():
            print(f"We lack day {END_OF_HISTORICAL_YEAR}-{END_OF_HISTORICAL_MONTH}-{day}")
            return (END_OF_HISTORICAL_YEAR, END_OF_HISTORICAL_MONTH, day)
    return None


def ingest_data_from_api_to_bronze(year:int, month:int=None, day:int=None)->None:
    api_data = fetch_historical_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        year=year, 
        month=month,
        day=day,
    )
    is_first_step_done = save_historical_weather_to_file(
        data=api_data, 
        year=year, 
        month=month, 
        day=day,
    )
    if is_first_step_done:
        data = load_historical_data(year=year, month=month, day=day)
        df = transform_historical_data(data, year=year, month=month, day=day)
        save_bronze_table(df, year=year, month=month, day=day)
        print(f"Ingestion attempt complete for: {year}-{month or None}-{day or None}")
    else:
        print(f"FAILED ingestion from the source: {year}-{month or None}-{day or None}")
        
def ingest_data_from_api_to_bronze_every_2_h(year:int, month:int=None, day:int=None):
    result = (year, month, day)
    if result and result[2] is not None:
        while result and result[2] is not None:
            ingest_data_from_api_to_bronze(*result)
            result = check_lacking_historical_data()
    elif result and result[1] is not None:
        while result and result[1] is not None:
            ingest_data_from_api_to_bronze(*result)
            result = check_lacking_historical_data()
    else:
        ingest_data_from_api_to_bronze(*result)
    return
    