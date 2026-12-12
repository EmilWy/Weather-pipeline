from weather_pipeline.transformations.spark_session import (
    create_spark_session
)
from weather_pipeline.transformations.bronze_to_silver import (
    read_files_from_bronze,
    read_dim_locations,
    join_fact_with_dim_loc,
    transform_bronze_to_silver,
    save_silver
)
from weather_pipeline.files_config.files_locations import SILVER_LOCATION

def run_silver_pipeline():

    spark = create_spark_session()

    try:
        bronze_df = read_files_from_bronze(spark)
        cities_df = read_dim_locations(spark)
        
        joined_fact_df = join_fact_with_dim_loc(bronze_df, cities_df)
   
        silver_df = transform_bronze_to_silver(joined_fact_df)
        
        save_silver(spark, silver_df)

    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_pipeline()