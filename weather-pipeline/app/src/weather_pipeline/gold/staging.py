from uuid import uuid4

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def write_to_staging(df: DataFrame, jdbc_url: str, db_properties: dict, staging_table: str) -> str:
    load_id = str(uuid4())

    staging_df = df.withColumn(
        "load_id",
        F.lit(load_id)
    )

    (
        staging_df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", staging_table)
        .option("user", db_properties["user"])
        .option("password", db_properties["password"])
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "5000")
        .mode("append")
        .save()
    )

    return load_id

def write_without_staging(df:DataFrame, jdbc_url: str, db_properties: dict, table: str)->None:
    (
        df
        .write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", db_properties["user"])
        .option("password", db_properties["password"])
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "5000")
        .mode("overwrite")
        .save()
    )
