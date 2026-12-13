from weather_pipeline.transformations.spark_session import create_gold_spark_session
from weather_pipeline.gold.staging import write_to_staging
from weather_pipeline.storage.db import get_connection
from weather_pipeline.files_config.files_locations import SILVER_LOCATION, BRONZE_LOCATION
import os
from dotenv import load_dotenv
load_dotenv()
from weather_pipeline.transformations.silver_to_gold import (
    build_daily_weather,
    build_monthly_weather
)
from weather_pipeline.storage.gold_table import (
    publish_daily_to_gold,
    publish_monthly_to_gold
)

JDBC_URL = (
    "jdbc:postgresql://weather-database:5432/weather_database"
)

DB_PROPERTIES = {
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}


def run_gold_pipeline():

    spark = create_gold_spark_session()
 
    try:
        silver_path = SILVER_LOCATION["path"] / SILVER_LOCATION["fact"]
        silver_df = spark.read.parquet(str(silver_path))

        daily_df = build_daily_weather(silver_df)
        monthly_df = build_monthly_weather(silver_df)

        daily_load_id = write_to_staging(
            daily_df,
            JDBC_URL,
            DB_PROPERTIES,
            "staging.stg_weather_daily"
        )

        monthly_load_id = write_to_staging(
            monthly_df,
            JDBC_URL,
            DB_PROPERTIES,
            "staging.stg_weather_monthly"
        )

        with get_connection() as conn:
            with conn.cursor() as cursor:
                publish_daily_to_gold(cursor, daily_load_id)
                publish_monthly_to_gold(cursor, monthly_load_id)

    finally:
        spark.stop()


#if __name__ == "__main__":
    