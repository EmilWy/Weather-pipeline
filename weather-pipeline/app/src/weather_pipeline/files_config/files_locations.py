from pathlib import Path

CITIES_CSV_PATH = Path("files_config/Cities.csv")

SOURCE_LOCATION = {
    "path": Path("data/open_meteo/historical"),
    "file": "response.json.gz",
}

BRONZE_LOCATION = {
    "path": Path("data/bronze/initial_load"),
    "file": "weather.parquet",
}

SILVER_LOCATION = {
    "path": Path("data/silver"),
    "fact": "fact",
    "dim": "dim",
    "file": ".parquet",
    "loc": "locations"
}

