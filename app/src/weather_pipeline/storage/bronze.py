import gzip
import json
from pathlib import Path
import pandas as pd
from weather_pipeline.ingestion.historical_weather_api import merge_prev_folder
from weather_pipeline.storage.db import finished_processing

FILES_LOCATION = Path("data/open_meteo/historical")
BRONZE_TABLE_PATH = Path("data/bronze/initial_load")

def load_historical_year(year:int, month:int=None, day:int=None)->list[dict]:
    if day is not None:
        file_location = FILES_LOCATION / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / "response.json.gz"
    elif month is not None:
        file_location = FILES_LOCATION / f"year={year}" / f"month={month:02d}" / "response.json.gz"
    else:
        file_location = FILES_LOCATION / f"year={year}" / "response.json.gz"
    
    with gzip.open(file_location, "rt", encoding="utf-8") as file:
        return json.load(file)

def transform_historical_year(data:list[dict], year:int, month:int=None, day:int=None)->pd.DataFrame:
    frames = []
    for city in data:
        hourly = city["hourly"]
        df = pd.DataFrame(
            {
                "timestamp_UTC": hourly["time"],
                "temperature_2m": hourly["temperature_2m"],
                "relative_humidity_2m" : hourly["relative_humidity_2m"],
                "precipitation": hourly["precipitation"],
                "wind_speed_10m": hourly["wind_speed_10m"],
            }
        )
        units = city["hourly_units"]
        df.insert(2, "temperature_2m_unit", units["temperature_2m"])
        df.insert(4, "relative_humidity_2m_unit", units["relative_humidity_2m"])
        df.insert(6, "precipitation_unit", units["precipitation"])
        df.insert(8, "wind_speed_10m_unit", units["wind_speed_10m"])

        df["latitude"] = city["latitude"]
        df["longitude"] = city["longitude"]
        
        df["year"] = year
        df["source"] = "open_meteo"
        df["model"] = "era5"
        df["hash"] = pd.util.hash_pandas_object(df, index=False).astype("int64")
        df["batch_id"] = f"load_{year}{month:02d}{day:02d}" if month and day else f"load_{year}{month:02d}" if month else f"load_{year}"
        df["ingested_at"] = pd.Timestamp.now(tz="Europe/Warsaw")
        
        frames.append(df)
    df = pd.concat(frames, ignore_index=True)
    return df

def save_bronze_table(df:pd.DataFrame, year:int, month:int=None, day:int=None)->None:
    if day is not None:
        output_dir = BRONZE_TABLE_PATH / f'year={year}' / f'month={month:02d}' / f'day={day:02d}'
        if day == 1:
            results = merge_prev_folder(save_bronze_table, year, "bronze", month)
            save_bronze_table(save_bronze_table)
        if month == 1 and day == 1:
            results = merge_prev_folder(save_bronze_table, year, "bronze")
            save_bronze_table(save_bronze_table)
    elif month is not None:
        output_dir = BRONZE_TABLE_PATH / f'year={year}' / f'month={month:02d}'
    else:
        output_dir = BRONZE_TABLE_PATH / f'year={year}'
        
    output_dir.mkdir(parents=True, exist_ok=True)
    
    output_file = output_dir / f"weather.parquet"
    
    df.to_parquet(output_file, index=False, engine="pyarrow", compression="snappy")
    finished_processing(output_dir, 'PROCESSED')
    print(f"Plik zapisany w formacie Parquet: {output_file}, liczba wierszy: {len(df)}")

def process_historical_year(year:int)->None:
    print(f"Starting to load year: {year}")
    data = load_historical_year(year)
    df = transform_historical_year(data, year)
    save_bronze_table(df, year)
    print(f"Finished loading year: {year}")
    
if __name__ == "__main__":
    YEAR = 2001
    process_historical_year(YEAR)
    # docker compose run --rm python-app python -c "import pyarrow.parquet as pq; 
    # print(pq.read_table(
        # 'data/bronze/weather/year=2025/weather.parquet'
        # ).slice(0, 10).to_pandas().to_string(index=False)
    #)"