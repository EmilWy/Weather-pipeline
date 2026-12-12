from weather_pipeline.storage.db_control_table import get_bronze_files_to_transform_to_silver
from weather_pipeline.files_config.files_locations import SILVER_LOCATION, BRONZE_LOCATION
from pyspark.sql.types import StringType
#import os
#from pathlib import Path
from pyspark.sql import (
    functions as F,
    Window,
    SparkSession,
    DataFrame
)

""" def get_files_sizes(files:list[Path])->list[tuple[float, Path]]:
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
 """

def read_files_from_bronze(spark: SparkSession) -> DataFrame:
    bronze_files = get_bronze_files_to_transform_to_silver()

    paths = [
        str(folder / BRONZE_LOCATION['file'])
        for folder in bronze_files
    ]
    if not paths:
        raise ValueError("No Bronze files available for Silver transformation")

    return spark.read.parquet(*paths)

def read_dim_locations(spark: SparkSession) -> DataFrame:
    df = spark.read.parquet(str(SILVER_LOCATION["path"] / SILVER_LOCATION["dim"] / SILVER_LOCATION["loc"]))
    
    for column in df.columns:
        if isinstance(df.schema[column].dataType, StringType):
            df = df.withColumn(column, F.trim(F.col(column)))
    return df

def join_fact_with_dim_loc(df_fact:DataFrame, df_dim_loc:DataFrame) -> DataFrame:
    dim_locations = F.broadcast(df_dim_loc)
    fact_weather = (
        df_fact.alias("fact")
        .join(
            dim_locations.alias("dim"),
            (
                (F.col("fact.latitude") == F.col("dim.actual_latitude")) &
                (F.col("fact.longitude") == F.col("dim.actual_longitude"))
            ),
            how="left"
        )
        .select(
            "fact.*",
            F.col("dim.city_id")
        )
        .drop("longitude", "latitude")
    )
    return fact_weather

def transform_bronze_to_silver(df):
    df_fact = (
        df.withColumn("year", F.year("timestamp_UTC"))
          .withColumn("month", F.month("timestamp_UTC"))
    )

    window = (
        Window
        .partitionBy("city_id", "timestamp_UTC", "model")
        .orderBy(F.col("ingested_at").desc())
    )

    df_fact = (
        df_fact
        .withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    return df_fact
    
def save_silver(spark: SparkSession, df: DataFrame) -> None:

    silver_path = SILVER_LOCATION["path"] / SILVER_LOCATION["fact"]
    silver_path_str = str(silver_path)

    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(
        silver_path_str
    )

    fs = hadoop_path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    # Ujednolicenie nazw kolumny czasu
    if "timestamp_utc" not in df.columns:
        if "timestamp_UTC" in df.columns:
            df = df.withColumnRenamed(
                "timestamp_UTC",
                "timestamp_utc"
            )
        else:
            raise ValueError(
                "DataFrame must contain timestamp_utc or timestamp_UTC"
            )

    df = (
        df
        .withColumn("year", F.year("timestamp_utc"))
        .withColumn("month", F.month("timestamp_utc"))
    )

    # Brak danych nie powinien nadpisywać istniejących danych
    if df.isEmpty():
        return

    # Pierwszy zapis
    if not fs.exists(hadoop_path):
        (
            df
            .repartition(4, "year", "month")
            .write
            .mode("overwrite")
            .partitionBy("year", "month")
            .parquet(silver_path_str)
        )
        return

    # Odczyt istniejącego Silver
    existing_df = spark.read.parquet(silver_path_str)

    # Miesiące, które wymagają aktualizacji
    affected_months = (
        df
        .select("year", "month")
        .distinct()
    )

    # Istniejące rekordy tylko z aktualizowanych miesięcy
    existing_affected_df = existing_df.join(
        affected_months,
        on=["year", "month"],
        how="inner"
    )

    # Połączenie istniejących i nowych danych
    merged_df = existing_affected_df.unionByName(df)

    # Deduplikacja - zachowujemy najnowszy rekord
    window = (
        Window
        .partitionBy(
            "city_id",
            "timestamp_utc",
            "model"
        )
        .orderBy(F.col("ingested_at").desc())
    )

    merged_df = (
        merged_df
        .withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    # Zapis wyłącznie zmienionych partycji
    (
        merged_df
        .repartition("year", "month")
        .write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("year", "month")
        .parquet(silver_path_str)
    )

        