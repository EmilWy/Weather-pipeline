from pyspark.sql import SparkSession


def create_spark_session():
    return (
        SparkSession.builder
        .appName("WeatherTransformation")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )
    
def create_gold_spark_session():
    return (
        SparkSession.builder
        .appName("WeatherTransformation")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.7.7"
        )
        .getOrCreate()
    )