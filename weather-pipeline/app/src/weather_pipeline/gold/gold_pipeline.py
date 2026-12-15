from weather_pipeline.transformations.spark_session import create_spark_session
from weather_pipeline.gold.staging import write_to_staging
from weather_pipeline.storage.db import get_connection
from weather_pipeline.files_config.files_locations import SILVER_LOCATION, JDBC_URL, DB_CONN
from weather_pipeline.transformations.silver_to_gold import (
    build_daily_weather,
    build_monthly_weather,
    read_tmp_silver_df
)
from weather_pipeline.storage.gold_table import (
    publish_daily_to_gold,
    publish_monthly_to_gold
)
import shutil


def run_gold_pipeline() -> None:
    spark = create_spark_session()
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
        spark.stop()

        if success and tmp_path.exists():
            shutil.rmtree(tmp_path)


#if __name__ == "__main__":
    