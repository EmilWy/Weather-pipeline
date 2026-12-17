from weather_pipeline.files_config.files_locations import SILVER_LOCATION, BRONZE_LOCATION
from pyspark.sql.types import StringType
#import os
from pathlib import Path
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

def read_files_from_bronze(spark: SparkSession, bronze_files:list[tuple[Path]]) -> DataFrame:

    paths = [
        str(folder / BRONZE_LOCATION['file'])
        for folder in bronze_files
    ]
    if not paths:
        raise ValueError("No Bronze files available for Silver transformation")

    return spark.read.parquet(*paths)

def save_tmp_silver_df(df:DataFrame)->None:
    tmp_path = (SILVER_LOCATION["path"]/ "batches_tmp")
    df.write.mode("overwrite").parquet(str(tmp_path))

def read_dim_locations(spark: SparkSession) -> DataFrame:
    df = spark.read.parquet(str(SILVER_LOCATION["path"] / SILVER_LOCATION["dim"] / SILVER_LOCATION["loc"]))
    
    for column in df.columns:
        if isinstance(df.schema[column].dataType, StringType):
            df = df.withColumn(column, F.trim(F.col(column)))
    return df

def join_fact_with_dim_loc(df_fact:DataFrame, df_dim_loc:DataFrame) -> DataFrame:
    # Func for deletion
    dim_locations = F.broadcast(df_dim_loc)
    if "city_id" in df_fact.columns:
        fact_weather = df_fact.drop("longitude", "latitude")
        return fact_weather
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

def drop_lat_and_long(df:DataFrame)->DataFrame:
    df_no_l_l = df.drop("longitude", "latitude")
    return df_no_l_l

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

    df = (
        df
        .withColumn("year", F.year("timestamp_UTC"))
        .withColumn("month", F.month("timestamp_UTC"))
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
            "timestamp_UTC",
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

        