from pathlib import Path

CITIES_CSV_PATH = Path("files_config/Cities.csv")

SOURCE_LOCATION = {
    "Path": Path("data/open_meteo/historical"),
    "file": "response.json.gz",
}

BRONZE_LOCATION = {
    "Path": Path("data/bronze/initial_load"),
    "file": "weather.parquet",
}

SILVER_LOCATION = {
    "Path": Path("data/silver"),
    "file": ".parquet",
}
