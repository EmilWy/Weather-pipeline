import requests
import json
import gzip
import time
from pathlib import Path


HISTORICAL_WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

def fetch_historical_weather(cities: list[dict], year:int) -> dict:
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
        
def save_historical_weather_to_file(data: dict, year:int):
    output_dir = Path(
        f"data/open_meteo/historical/year={year}"
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    
    temp_path = output_dir / "response.json.gz.tmp"
    final_path = output_dir / "response.json.gz"

    with gzip.open(temp_path, "wt", encoding="utf-8") as file:
        json.dump(data, file)

    temp_path.replace(final_path)

    