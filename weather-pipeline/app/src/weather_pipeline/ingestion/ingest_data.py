from weather_pipeline.ingestion.weather_api import fetch_weather, save_historical_weather_to_file
from weather_pipeline.files_config.files_locations import CITIES_CSV_PATH, BRONZE_LOCATION
from weather_pipeline.utility.get_cities import load_cities_from_csv
from weather_pipeline.ingestion.bronze import load_historical_data, transform_historical_data, save_bronze_table
from weather_pipeline.files_config.dates import (
    START_YEAR,
    get_current_dates
)
from typing import Literal
import pendulum

# 2001 -> 2026.12.01 (curr - 7 days)
# 2001, 2002, 2003, ..., 2025 ((curr-7days).year-1)
# 2026.01, 2026.02, ..., 2026.11 ((curr-7days).month-1)
# 2026.12.01, ... -> turn on daily update from historical

def check_lacking_historical_data(dates:dict|None=None) ->  tuple[str, int, int | None, int | None]:
    """_summary_
    Args:
        dates (dict | None, optional): pass over configurated dates, so they are not upaded every time
    Returns:
        tuple[str, int, int | None, int | None]: 
    If a year is missing -> return year for ingestion non-inclusive the most recent
    If a month is missing -> return month for ingestion non-inclusive the most recent
    If a day is mossing -> return day for inegtion inclusive
    
    If (current date - 7 days) threshold is passed then change ingestion models 
        from "historic" to "actual"
    """
    if dates is None:
        dates = get_current_dates()

    bronze_dir_base = BRONZE_LOCATION["path"]

    current_date = dates["CURRENT_DATE"].date()
    historical_year = dates["END_OF_HISTORICAL_YEAR"]
    historical_month = dates["END_OF_HISTORICAL_MONTH"]
    historical_day = dates["END_OF_HISTORICAL_DAY"]
    
    for year in range(START_YEAR, historical_year):
        path = bronze_dir_base / f"year={year}"
        if not path.exists():
            print(f"We lack historic year {year}")
            return ("historic", year, None, None)
    
    
    for month in range(1, historical_month):
        path = bronze_dir_base / f"year={historical_year}" / f"month={month}"
        if not path.exists():
            print(f"We lack historic month {historical_year}-{month}")
            return ("historic", historical_year, month, None)
    
    for day in range(1, historical_day):
        path = bronze_dir_base / f"year={historical_year}" / f"month={historical_month}" / f"day={day}"
        if not path.exists():
            print(f"We lack historic day {historical_year}-{historical_month}-{day}")
            return ("historic", historical_year, historical_month, day)
            
    # Check if we hit historical threshold, if yes -> change model
    actual_start = current_date.subtract(days=6)
    for current_day in pendulum.interval(actual_start, current_date).range("days"):

        year = current_day.year
        month = current_day.month
        day = current_day.day

        path = bronze_dir_base / f"year={year}" / f"month={month}" / f"day={day}"

        if not path.exists():
            print(f"We lack actual day {year}-{month}-{day}")
            return ("actual", year, month, day)
            
    return None

def ingest_data_from_api_to_bronze(source:Literal["historic", "actual"], year:int, month:int=None, day:int=None)->None:
    """_summary_
    Args:
        source (Literal[historic, actual]): what api source should be used
        year (int): year to ingest
        month (int, optional): month to ingest of specified year
        day (int, optional): specific day to ingest, "month" cannot be None. Defaults to None.
    1. Fetch data from source (use historic (up to 5 days in the past) or actual data)
    2. Save raw data ingo gzip files
    3. Upon succesfull ingestion - save data to parquet files into bronze layer using Pandas
    """
    api_data = fetch_weather(
        load_cities_from_csv(CITIES_CSV_PATH), 
        year=year, 
        month=month,
        day=day,
        source=source
    )
    is_first_step_done = save_historical_weather_to_file(
        data=api_data, 
        year=year, 
        month=month, 
        day=day,
    )
    if is_first_step_done:
        data = load_historical_data(year=year, month=month, day=day)
        df = transform_historical_data(data, year=year, month=month, day=day)
        save_bronze_table(df, year=year, month=month, day=day)
        print(f"Ingestion attempt complete for: {year}-{month or None}-{day or None}")
    else:
        print(f"FAILED ingestion from the source: {year}-{month or None}-{day or None}")
        
def ingest_data_from_api_to_bronze_every_2_h():
    """_summary_
    Decide what data should be ingested to bronze,
    1. If a year od data - do single ingestion of a whole year
    2. If amount of data is smaller than a year - ingest all months and days
    "result" = ("actual/historical", year, month, day)
    """
    
    dates = get_current_dates()
    result = check_lacking_historical_data(dates)
    
    """ if result and result[3] is not None:
        while result and result[3] is not None:
            ingest_data_from_api_to_bronze(*result)
            result = check_lacking_historical_data(dates) """
    
    # Month will not be None until all months and all days within last month are ingested
    if result and result[2] is not None:
        while result and result[2] is not None:
            ingest_data_from_api_to_bronze(*result)
            result = check_lacking_historical_data(dates)
    # Year
    else:
        ingest_data_from_api_to_bronze(*result)
        
    return
    