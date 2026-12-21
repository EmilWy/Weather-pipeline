from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from weather_pipeline.files_config.files_locations import SILVER_LOCATION
from weather_pipeline.storage.gold_table import check_if_city_table_empty


def build_dim_cities(spark: SparkSession):
    if check_if_city_table_empty():
        file_loc = (
            SILVER_LOCATION["path"] / 
            SILVER_LOCATION['dim'] / 
            SILVER_LOCATION['loc'] /
            f'{SILVER_LOCATION["dim"]}_{SILVER_LOCATION["loc"]}{SILVER_LOCATION["file"]}'
        )
        if file_loc.exists():
            city_df = spark.read.parquet(str(file_loc))
            city_df = city_df.drop("actual_latitude", "actual_longitude")
            return city_df
    return None

def build_daily_weather(df):
    daily_df = (
        df
        .groupBy(
            "city",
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
            "city",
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
