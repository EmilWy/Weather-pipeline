import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()
# ---------------------------------------------------------------
# Do NOT Change - START
# ---------------------------------------------------------------
VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

HISTORICAL_WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
CURRENT_WEATHER_URL = "https://api.open-meteo.com/v1/forecast"

# ---------------------------------------------------------------
# Do NOT Change - END
# ---------------------------------------------------------------

JDBC_URL = (
    "jdbc:postgresql://weather-database:5432/weather_database"
)

DB_CONN = {
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}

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

