from weather_pipeline.gold.staging import write_to_staging, write_without_staging
from weather_pipeline.storage.db import get_connection
from weather_pipeline.files_config.files_locations import SILVER_LOCATION, JDBC_URL, DB_CONN
from weather_pipeline.gold.silver_to_gold import (
    build_daily_weather,
    build_monthly_weather,
    read_tmp_silver_df,
    build_dim_cities,
)
from weather_pipeline.storage.gold_table import (
    publish_daily_to_gold,
    publish_monthly_to_gold
)
import shutil
from pyspark .sql import SparkSession

def run_gold_pipeline(spark:SparkSession) -> None:
    #spark = create_spark_session()
    tmp_path = SILVER_LOCATION["path"] / "batches_tmp"
    success = False

    try:
        silver_path = SILVER_LOCATION["path"] / SILVER_LOCATION["fact"]

        df = read_tmp_silver_df(spark)

        silver_df = (
            df if df is not None
            else spark.read.parquet(str(silver_path))
        )

        daily_df = build_daily_weather(silver_df)
        monthly_df = build_monthly_weather(silver_df)
        
        cities_df = build_dim_cities(spark)
        if cities_df is not None:
            write_without_staging(
                cities_df,
                JDBC_URL,
                DB_CONN,
                "gold.dim_city"
            )

        daily_load_id = write_to_staging(
            daily_df,
            JDBC_URL,
            DB_CONN,
            "staging.stg_weather_daily"
        )

        monthly_load_id = write_to_staging(
            monthly_df,
            JDBC_URL,
            DB_CONN,
            "staging.stg_weather_monthly"
        )

        with get_connection() as conn:
            with conn.cursor() as cursor:
                publish_daily_to_gold(cursor, daily_load_id)
                publish_monthly_to_gold(cursor, monthly_load_id)

        success = True

    finally:
        if success and tmp_path.exists():
            shutil.rmtree(tmp_path)

    