from weather_pipeline.gold.gold_pipeline import run_gold_pipeline
from weather_pipeline.silver.silver_pipeline import run_silver_pipeline
from weather_pipeline.transformations.spark_session import create_spark_session


def run_weather_pipeline():
    spark = create_spark_session()

    try:
        run_silver_pipeline(spark)
        run_gold_pipeline(spark)

    finally:
        spark.stop()

