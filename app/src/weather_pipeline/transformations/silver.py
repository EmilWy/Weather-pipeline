from weather_pipeline.storage.db_control_table import get_bronze_files_to_transform_to_silver
import os
from pathlib import Path
from pyspark.sql import (
    functions as F,
    SparkSession,
)

def get_files_sizes(files:list[Path])->list[tuple[float, Path]]:
    return [
        (os.path.getsize(file / 'weather.parquet')/1024/1024, file) 
        for file in files
    ]


def devide_tasks_based_on_file_sizes(unprocessed_files:list[tuple[Path]])->list[list[Path]]:
    workers=[]
    worker_sizes=[]

    for size, file in sorted(unprocessed_files, reverse=True):
        for i, current_size in enumerate(worker_sizes):
            if current_size + size <= 20.0: # 20Mb
                workers[i].append(file)
                worker_sizes[i] += size
                break
        else:
            workers.append([file])
            worker_sizes.append(size)

    return workers

def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("WeatherPipeline")
        .config("spark.sql.session.timeZone", "Europe/Warsaw")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    return spark

def read_files_from_bronze(spark: SparkSession) -> DataFrame:
    bronze_files = get_bronze_files_to_transform_to_silver()

    paths = [
        str(folder / "weather.parquet")
        for folder in bronze_files
    ]
    if not paths:
        raise ValueError("No Bronze files available for Silver transformation")

    return spark.read.parquet(*paths)

def transform_bronze_to_silver(df: DataFrame) -> DataFrame:
    
    df = (
        df
        .withColumn("year", F.year("timestamp_UTC"))
        .withColumn("month", F.month("timestamp_UTC"))
    )

    