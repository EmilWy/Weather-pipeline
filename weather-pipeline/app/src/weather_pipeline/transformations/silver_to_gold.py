from pyspark.sql import functions as F, SparkSession, DataFrame
from weather_pipeline.files_config.files_locations import SILVER_LOCATION

def build_daily_weather(df):
    daily_df = (
        df
        .groupBy(
            "city_id",
            F.to_date("timestamp_UTC").alias("date")
        )
        .agg(
            F.round(F.avg("temperature_2m"), 2).alias("temperature_avg"),
            F.round(F.min("temperature_2m"), 2).alias("temperature_min"),
            F.round(F.max("temperature_2m"), 2).alias("temperature_max"),

            F.round(F.avg("relative_humidity_2m"), 2).alias("humidity_avg"),
            F.round(F.min("relative_humidity_2m"), 2).alias("humidity_min"),
            F.round(F.max("relative_humidity_2m"), 2).alias("humidity_max"),

            F.round(F.sum("precipitation"), 2).alias("precipitation_sum"),

            F.round(F.avg("wind_speed_10m"), 2).alias("wind_speed_avg"),
            F.round(F.min("wind_speed_10m"), 2).alias("wind_speed_min"),
            F.round(F.max("wind_speed_10m"), 2).alias("wind_speed_max"),

            F.count("*").alias("sample_count") # should be 24 (24h in a day)
        )
        #.orderBy(F.col("city_id").asc(), F.col("date").asc())
    )
    return daily_df

def build_monthly_weather(df):
    monthly_df = (
        df
        .groupBy(
            "city_id",
            F.year(F.col("timestamp_UTC")).alias("year"),
            F.month(F.col("timestamp_UTC")).alias("month")
        )
        .agg(
            F.round(F.avg("temperature_2m"), 2).alias("temperature_avg"),
            F.round(F.min("temperature_2m"), 2).alias("temperature_min"),
            F.round(F.max("temperature_2m"), 2).alias("temperature_max"),

            F.round(F.avg("relative_humidity_2m"), 2).alias("humidity_avg"),
            F.round(F.min("relative_humidity_2m"), 2).alias("humidity_min"),
            F.round(F.max("relative_humidity_2m"), 2).alias("humidity_max"),

            F.round(F.sum("precipitation"), 2).alias("precipitation_sum"),

            F.round(F.avg("wind_speed_10m"), 2).alias("wind_speed_avg"),
            F.round(F.min("wind_speed_10m"), 2).alias("wind_speed_min"),
            F.round(F.max("wind_speed_10m"), 2).alias("wind_speed_max"),

            (F.count("*")/24).alias("sample_count") # should be equal to days in a month
        )
        #.orderBy(F.col("city_id").asc(), F.col("year").asc(), F.col("month").asc())
    )
    return monthly_df

def read_tmp_silver_df(spark:SparkSession)->DataFrame|None:
    tmp_path = SILVER_LOCATION["path"] / "batches_tmp"

    if not tmp_path.exists():
        return None

    return spark.read.parquet(str(tmp_path))
