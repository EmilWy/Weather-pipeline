from weather_pipeline.storage.db_control_table import set_silver_status_as, get_bronze_files_to_transform_to_silver
from weather_pipeline.silver.bronze_to_silver import (
    read_files_from_bronze,
    drop_lat_and_long,
    read_dim_locations,
    join_fact_with_dim_loc,
    transform_bronze_to_silver,
    save_tmp_silver_df,
    save_silver
)
from pyspark.sql import SparkSession

def run_silver_pipeline(spark: SparkSession):
    #spark = create_spark_session()
    silver_df = None
    files = get_bronze_files_to_transform_to_silver()
    
    if not files:
        return 
    try:
        bronze_df = read_files_from_bronze(spark, files)
        clean_df = drop_lat_and_long(bronze_df)
        
        #cities_df = read_dim_locations(spark)
        #joined_fact_df = join_fact_with_dim_loc(bronze_df, cities_df)
        
        silver_df = transform_bronze_to_silver(clean_df)
        save_tmp_silver_df(silver_df)
        
        save_silver(spark, silver_df)
        set_silver_status_as(files, "PROCESSED")
        
    except Exception as e:
        set_silver_status_as(files, status="FAILED", error=str(e))
        raise
