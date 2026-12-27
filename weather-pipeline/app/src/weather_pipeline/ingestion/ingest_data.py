from typing import Literal

import pendulum

from weather_pipeline.files_config.dates import (
    START_YEAR,
    get_current_dates,
)
from weather_pipeline.files_config.files_locations import CITIES_CSV_PATH
from weather_pipeline.ingestion.bronze import (
    load_historical_data,
    save_bronze_table,
    transform_historical_data,
)
from weather_pipeline.ingestion.weather_api import (
    fetch_weather,
    save_historical_weather_to_file,
)
from weather_pipeline.storage.db_control_table import check_latest_ingestion
from weather_pipeline.utility.get_cities import load_cities_from_csv

# 2001 -> 2026.12.01 (curr - 7 days)
# 2001, 2002, 2003, ..., 2025 ((curr-7days).year-1)
# 2026.01, 2026.02, ..., 2026.11 ((curr-7days).month-1)
# 2026.12.01, ... -> turn on daily update from historical

def check_lacking_historical_data(dates: dict | None = None) -> tuple[str, pendulum.Date, pendulum.Date] | None:

    if dates is None:
        dates = get_current_dates()

    latest_ingestion = check_latest_ingestion()

    # Początek zakresu
    if latest_ingestion is None:
        start_date = pendulum.date(START_YEAR, 1, 1)
    else:
        start_date = pendulum.date(
            latest_ingestion.year,
            latest_ingestion.month,
            latest_ingestion.day,
        )

    historical_end = dates["END_OF_HISTORICAL_DATE"]
    today = dates["CURRENT_DATE"].date()
    
    print(f"Lastest date in ingestion: {start_date}")
    print(f"Historical cutoff: {historical_end}")
    print(f"Today's date: {today}")
    
    max_end_date = start_date.add(years=1)

    if start_date < historical_end:
        end_date = min(max_end_date, historical_end)
        print("a")

        return ("historic", start_date, end_date)

    if start_date < today:
        end_date = min(max_end_date, today)
        print("b")
        return ("actual", start_date, end_date)

    return None

def ingest_data_from_api_to_bronze(source:Literal["historic", "actual"], start:pendulum.Date, end:pendulum.Date)->None:

    api_data = fetch_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        start=start,
        end=end,
        source=source
    )
    source_file = save_historical_weather_to_file(
        data=api_data,
        start=start,
        end=end,
    )
    if source_file is not None:
        data = load_historical_data(source_file)
        df = transform_historical_data(data, start, end)
        save_bronze_table(df, source_file)
        print(f"Ingestion attempt complete for: {start}-{end}")
    else:
        print(f"FAILED ingestion from the source: {start}-{end}")
        
def ingest_data_from_api_to_bronze_every_2_h():
    dates = get_current_dates()
    result = check_lacking_historical_data(dates)

    ingest_data_from_api_to_bronze(*result)
    