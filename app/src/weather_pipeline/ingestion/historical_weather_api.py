import requests
import json
import gzip
from pathlib import Path
from weather_pipeline.storage.db_control_table import new_batch_insert, set_status_by_source
from weather_pipeline.utility.paths import create_file_path
from weather_pipeline.utility.dates import transform_date
from weather_pipeline.files_config.locations import SOURCE_LOCATION
from weather_pipeline.utility.merge_files import merge_prev_folder

HISTORICAL_WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

def fetch_historical_weather(cities: list[dict], year:int, month:int=None, day:int=None,  source_model:str="era5") -> list[dict]:
    date_transformation = transform_date(year, month, day)
    params = {
        "latitude": ",".join(city["latitude"] for city in cities),
        "longitude": ",".join(city["longitude"] for city in cities),
        "start_date": date_transformation['date_start_str'],
        "end_date": date_transformation['date_end_str'],
        "hourly": ",".join(VARIABLES),
        "models": source_model,
        "timezone": "GMT",
    }
    for i in range(3):
        try:
            response = requests.get(
                HISTORICAL_WEATHER_URL, 
                params=params,
                timeout = 50,
                )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            print(f"{i} TRY, Request failed: {e}. Retrying...")
            continue


def save_json_gzip(data:list[dict], file_location:Path) -> bool:
    file_location.parent.mkdir(parents=True,exist_ok=True,)
    file_location_tmp = file_location.with_name(file_location.name + ".tmp")

    try:
        with gzip.open(file_location_tmp, "wt", encoding="utf-8") as file:
            json.dump(data, file)
        file_location_tmp.replace(file_location)
    finally:
        if file_location_tmp.exists():
            file_location_tmp.unlink()
            return False
        return True

def register_weather_batch(year: int,  month: int = None, day: int = None, folder: Path = None):
    dates = transform_date(year, month, day)

    return new_batch_insert(
        dates["date_start_datetime_UTC"],
        dates["date_end_datetime_UTC"],
        folder,
    )

def save_historical_weather_to_file(data: list[dict], year: int, month: int = None,  day: int = None) -> None:
    if day is not None:
        if day == 1:
            results = merge_prev_folder("open_meteo", year, month)
            save_historical_weather_to_file(results)
        if month == 1 and day == 1:
            results = merge_prev_folder("open_meteo", year)
            save_historical_weather_to_file(results)

    source_file_location = create_file_path(
        SOURCE_LOCATION["Path"], 
        SOURCE_LOCATION["file"], 
        year, 
        month, 
        day,
    )
    is_sucess = save_json_gzip(data, source_file_location)
    register_weather_batch(year, month, day, source_file_location.parent)
    if is_sucess:
        set_status_by_source(
            source_path=source_file_location.parent, 
            result='PROCESSING',
        )
    else:
        set_status_by_source(
            source_path=source_file_location.parent, 
            result='FAILED',
        )


'''  
def merge_prev_year(year:int) -> None:
    prev_year = year - 1
    prev_year_dict = Path(f'data/open_meteo/historical/year={prev_year}')
    # Check if the previous year's file count
    files = list(prev_year_dict.glob("*.json.gz"))
    
    if len(files) > 1:
        print(f"Previous year {prev_year} has more than one file. Merging...")
        merged_data = None
        for file in os.listdir(prev_year_dict):
            with gzip.open(prev_year_dict / file, "rt", encoding="utf-8") as f:
                if merged_data is None:
                    merged_data = json.load(f)
                    continue
                merged_data.extend(json.load(f))
        save_historical_weather_to_file(merged_data, prev_year) 
'''
    
    