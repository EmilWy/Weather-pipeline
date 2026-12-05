from importlib.resources import files
import pandas as pd

import requests
import json
import gzip
from pathlib import Path

#from weather_pipeline.storage.bronze import save_bronze_table


HISTORICAL_WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

def fetch_historical_weather(cities: list[dict], year:int) -> list[dict]:
    params = {
        "latitude": ",".join(city["latitude"] for city in cities),
        "longitude": ",".join(city["longitude"] for city in cities),
        "start_date": f"{year}-01-01",
        "end_date": f"{year}-12-31",
        "hourly": ",".join(VARIABLES),
        "models": "era5",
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
        
def save_historical_weather_to_file(data: list[dict], year:int, month:int=None, day:int=None) -> None:
    if day and not month:
        raise ValueError("If day is provided, month must also be provided.")
    if day and (day < 1 or day > 31):
        raise ValueError("Day must be between 1 and 31.")
    if month and (month < 1 or month > 12):
        raise ValueError("Month must be between 1 and 12.")
    
    if day is not None:
        output_dir = Path(
            f"data/open_meteo/historical/year={year}/month={month:02d}/day={day:02d}"
        )
        if day == 1:
            results = merge_prev_folder(year, "open_meteo", month)
            save_historical_weather_to_file(results)
        if month == 1 and day == 1:
            results = merge_prev_folder(year, "open_meteo")
            save_historical_weather_to_file(results)
    elif month is not None:
        output_dir = Path(
            f"data/open_meteo/historical/year={year}/month={month:02d}"
        )
    else:
        output_dir = Path(
            f"data/open_meteo/historical/year={year}"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    
    temp_path = output_dir / "response.json.gz.tmp"
    final_path = output_dir / "response.json.gz"

    with gzip.open(temp_path, "wt", encoding="utf-8") as file:
        json.dump(data, file)

    temp_path.replace(final_path)


def merge_prev_folder(year: int, source: str, month: int = None) -> None:
    if source == "open_meteo":
        base_path = Path("data/open_meteo/historical")
        pattern = ("month=*/response.json.gz" if month is None else "day=*/response.json.gz")

    elif source == "bronze":
        base_path = Path("data/bronze/initial_load")
        pattern = ("month=*/weather.parquet" if month is None else "day=*/weather.parquet")
    
    else:
        raise ValueError(f"Unknown source: {source}")

    prev_month = (12 if month == 1 else month - 1) if month is not None else None
    prev_year = year - 1 if month in (None, 1) else year

    prev_dir = base_path / f"year={prev_year}"
    if prev_month is not None:
        prev_dir /= f"month={prev_month:02d}"

    if not prev_dir.exists():
        return
    
    files = sorted(prev_dir.glob(pattern))

    if len(files) <= 1:
        return
    
    print(f"Merging {source}: {prev_dir}")
    if source == "open_meteo":
        merged_data = []
        for file in files:
            with gzip.open(file, "rt", encoding="utf-8") as f:
                merged_data.extend(json.load(f))
        return (merged_data, prev_year, prev_month)
        
    elif source == "bronze":
        frames = [pd.read_parquet(file) for file in files]
        merged_data = pd.concat(frames, ignore_index=True)
        return (merged_data, prev_year, prev_month)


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
    
    