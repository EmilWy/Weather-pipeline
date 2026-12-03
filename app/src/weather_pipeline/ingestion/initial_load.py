import csv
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
     api_data = fetch_historical_weather(load_cities_from_csv(CITIES_CSV_PATH), year)
     save_historical_weather_to_file(api_data, year)

if __name__ == "__main__":
    YEAR = 2001
    ingest_year(YEAR)