import csv
from weather_pipeline.ingestion.historical_weather_api import fetch_historical_weather, save_historical_weather_to_file
from weather_pipeline.utility.dates import transform_date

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
        year,
    )
    save_historical_weather_to_file(data=api_data, year=year)

def ingest_month(year:int, month:int)->None:
    api_data = fetch_historical_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        year=year, 
        month=month,
    )
    save_historical_weather_to_file(data=api_data, year=year, month=month)
     
def ingest_day(year:int, month:int, day:int)->None:
    api_data = fetch_historical_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        year=year, 
        month=month,
        day=day,
    )
    
    save_historical_weather_to_file(
        data=api_data, year=year, month=month, day=day)

if __name__ == "__main__":
    YEAR = 2001
    ingest_year(YEAR)