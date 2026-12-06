import csv
import pendulum
from weather_pipeline.ingestion.historical_weather_api import fetch_historical_weather, save_historical_weather_to_file

CITIES_CSV_PATH = "files_config/Cities.csv"

def load_cities_from_csv(file_path: str) -> list[dict]:
    with open(file_path, mode="r", encoding="utf-8") as csvfile:
        data = csv.DictReader(csvfile)
        return [
            {
                'city_id': row['city_id'],
                'city': row['city'],
                'country': row['country'],
                'latitude': row['latitude'],
                'longitude': row['longitude'],
            } for row in data
        ]
        
def ingest_year(year:int)->None:
    api_data = fetch_historical_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        year
    )
    save_historical_weather_to_file(data=api_data, year=year)

def ingest_month(year:int, month:int)->None:
    # Used pendulum to accompany different months length, as well with leap year
    date_start = pendulum.datetime(year, month, 1, tz="Europe/Warsaw")
    date_end = date_start.add(months=1).subtract(days=1)
    
    api_data = fetch_historical_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        year=year, 
        month_s=date_start.month, 
        day_s=date_start.day, 
        month_e=date_end.month, 
        day_e=date_end.day
    )
    save_historical_weather_to_file(data=api_data, year=year, month=date_start.month)
     
def ingest_day(year:int, month:int, day:int)->None:
    date_start = date_end = pendulum.datetime(year, month, day, tz="Europe/Warsaw")
    api_data = fetch_historical_weather(
            load_cities_from_csv(CITIES_CSV_PATH), 
            year=year, 
            month_s=date_start.month, 
            day_s=date_start.day, 
            month_e=date_end.month, 
            day_e=date_end.day
        )
    save_historical_weather_to_file(data=api_data, year=year, month=date_start.month, day=date_start.day)

if __name__ == "__main__":
    YEAR = 2001
    ingest_year(YEAR)