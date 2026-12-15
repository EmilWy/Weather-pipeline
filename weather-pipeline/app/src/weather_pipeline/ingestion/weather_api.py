import requests
from typing import Literal
import json
import gzip
from pathlib import Path
from weather_pipeline.storage.db_control_table import new_batch_insert, set_status_by_source
from weather_pipeline.utility.get_paths import create_file_path
from weather_pipeline.utility.transform_dates import transform_date
from weather_pipeline.files_config.files_locations import (
    SOURCE_LOCATION,
    HISTORICAL_WEATHER_URL, 
    CURRENT_WEATHER_URL,
    VARIABLES
)

def fetch_weather(
    cities:list[dict], 
    year:int, 
    month:int=None, 
    day:int=None, 
    source:Literal["historic", "actual"]="historic"
) -> dict | list[dict]:

    urls = {
        "historic": HISTORICAL_WEATHER_URL,
        "actual": CURRENT_WEATHER_URL,
    }
    
    date_transformation = transform_date(year, month, day)

    params = {
        "latitude": ",".join(str(city["latitude"]) for city in cities),
        "longitude": ",".join(str(city["longitude"]) for city in cities),
        "start_date": date_transformation["date_start_str"],
        "end_date": date_transformation["date_end_str"],
        "hourly": ",".join(VARIABLES),
        "timezone": "GMT",
    }

    if source == "actual":
        params["forecast_days"] = 0

    for i in range(3):
        try:
            response = requests.get(
                urls[source],
                params=params,
                timeout=50,
            )
            response.raise_for_status()
            return [
                {**weather, "city_id": city["city_id"]}
                for city, weather in zip(cities, response.json())
            ]

        except requests.RequestException as e:
            print(f"{i + 1} TRY, Request failed: {e}. Retrying...")

    raise RuntimeError(f"Failed to fetch {source} weather after 3 attempts.")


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
    """ if day is not None:
        if day == 1:
            result = merge_prev_folder("open_meteo", year, month)
            if month == 1:
                result = merge_prev_folder("open_meteo", year)
        if result:
            save_historical_weather_to_file(*result)
 """
    source_file_location = create_file_path(
        SOURCE_LOCATION["path"], 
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
        return True
    else:
        set_status_by_source(
            source_path=source_file_location.parent, 
            result='FAILED',
        )
        return False

    