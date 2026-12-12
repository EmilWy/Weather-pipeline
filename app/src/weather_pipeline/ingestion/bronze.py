import gzip
import json
from pathlib import Path
import pandas as pd
from weather_pipeline.storage.db_control_table import set_status_by_source, insert_bronze_path
from weather_pipeline.utility.get_paths import create_file_path
from weather_pipeline.utility.get_cities import load_cities_from_csv
from weather_pipeline.files_config.files_locations import (
    SOURCE_LOCATION, 
    BRONZE_LOCATION, 
    SILVER_LOCATION,
    CITIES_CSV_PATH
)

def load_historical_data(year:int, month:int=None, day:int=None)->tuple[Path, list[dict]]:
    file_location = create_file_path(SOURCE_LOCATION["path"], SOURCE_LOCATION["file"], year, month, day)
    with gzip.open(file_location, "rt", encoding="utf-8") as file:
        return json.load(file)

def transform_historical_data(data:list[dict], year:int, month:int=None, day:int=None)->pd.DataFrame:
    if data is None:
        return
    create_silver_dim_cities(data=data)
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

def save_df_parquet(data:pd.DataFrame, file_location:Path)->bool:
    file_location.parent.mkdir(parents=True, exist_ok=True)
    try:
        data.to_parquet(
            file_location, 
            index=False, 
            engine="pyarrow", 
            compression="snappy",
        )
        print(f"Plik zapisany w formacie Parquet: {file_location}, liczba wierszy: {len(data)}")
        return True
    except ValueError:
        print(f"Error zapisu pliku Parquet: {file_location}")
        return False
    
    
def save_bronze_table(df:pd.DataFrame, year:int, month:int=None, day:int=None)->None:
    """ if day is not None:
        if day == 1:
            result = merge_prev_folder("bronze", year, month)
        if month == 1 and day == 1:
            result = merge_prev_folder("bronze", year)
        if result:
            save_bronze_table(*result) """
            
    source_file_location = create_file_path(
        SOURCE_LOCATION["path"], 
        SOURCE_LOCATION["file"], 
        year, 
        month, 
        day,
    ) 
    bronze_file_location = create_file_path(
        BRONZE_LOCATION["path"], 
        BRONZE_LOCATION["file"], 
        year, 
        month, 
        day,
    )
    is_sucess = save_df_parquet(df, bronze_file_location)
    if is_sucess == True:
        insert_bronze_path(
            source_path=source_file_location.parent, 
            bronze_path=bronze_file_location.parent
        )
        set_status_by_source(
            source_path=source_file_location.parent, 
            result='PROCESSED',
        )
    else:
        set_status_by_source(
            source_path=source_file_location.parent, 
            result='FAILED',
        )
    

def process_historical_year(year:int)->None:
    print(f"Starting to load year: {year}")
    
    data = load_historical_data(year)
    df = transform_historical_data(data, year)
    if df is not None:
        save_bronze_table(df, year)
        print(f"Finished loading year: {year}")
    else:
        print(f"FAILITURE while loading year: {year}")
        
def create_silver_dim_cities(data: list[dict]) -> None:
    silver_path = SILVER_LOCATION["path"] / SILVER_LOCATION["dim"] / SILVER_LOCATION["loc"]
    silver_path.mkdir(parents=True, exist_ok=True)
    dim_locations_path = silver_path / "dim_locations.parquet"

    if not silver_path.exists():
        cities = load_cities_from_csv(CITIES_CSV_PATH)
        if len(data) != len(cities):
            raise ValueError(
                f"Number of API responses ({len(data)}) "
                f"does not match number of cities ({len(cities)})."
            )
        
        locations = []

        for city, response in zip(cities, data):
            locations.append({
                "city_id": city["city_id"],
                "city": city["city"],
                "country": city["country"],

                "latitude": float(city["latitude"]),
                "longitude": float(city["longitude"]),

                # Actual coordinates returned by Open-Meteo
                "actual_latitude": response["latitude"],
                "actual_longitude": response["longitude"],
            })

        dim_locations = pd.DataFrame(locations)

        dim_locations.to_parquet(
            dim_locations_path,
            index=False
        )
        print(f"Created: {dim_locations_path}")
    else:
        print(f"Dim_cities already exists, skipping: {dim_locations_path}")



if __name__ == "__main__":
    YEAR = 2001
    process_historical_year(YEAR)
    # docker compose run --rm python-app python -c "import pyarrow.parquet as pq; 
    # print(pq.read_table(
        # 'data/bronze/weather/year=2025/weather.parquet'
        # ).slice(0, 10).to_pandas().to_string(index=False)
    #)"