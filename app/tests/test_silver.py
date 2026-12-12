
import pytest
from datetime import datetime

from pyspark.sql import SparkSession

from weather_pipeline.transformations import bronze_to_silver


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("weather-pipeline-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    yield session
    session.stop()


# ---------------------------------------------------------
# BRONZE
# ---------------------------------------------------------

def test_read_files_from_bronze(spark, tmp_path, monkeypatch):
    folder1 = tmp_path / "batch_1"
    folder2 = tmp_path / "batch_2"

    folder1.mkdir()
    folder2.mkdir()

    data = [
        (1, datetime(2026, 1, 10), "GFS"),
        (2, datetime(2026, 1, 11), "ECMWF"),
    ]

    columns = ["city_id", "timestamp_UTC", "model"]

    df1 = spark.createDataFrame(data[:1], columns)
    df2 = spark.createDataFrame(data[1:], columns)

    df1.write.parquet(str(folder1 / "weather.parquet"))
    df2.write.parquet(str(folder2 / "weather.parquet"))

    monkeypatch.setattr(
        bronze_to_silver,
        "get_bronze_files_to_transform_to_silver",
        lambda: [folder1, folder2]
    )

    monkeypatch.setattr(
        bronze_to_silver,
        "BRONZE_LOCATION",
        {"file": "weather.parquet"}
    )

    result = bronze_to_silver.read_files_from_bronze(spark)

    assert result.count() == 2

    assert set(result.columns) == {
        "city_id",
        "timestamp_UTC",
        "model"
    }


def test_read_files_from_bronze_no_files(spark, monkeypatch):
    monkeypatch.setattr(
        bronze_to_silver,
        "get_bronze_files_to_transform_to_silver",
        lambda: []
    )

    with pytest.raises(
        ValueError,
        match="No Bronze files available"
    ):
        bronze_to_silver.read_files_from_bronze(spark)


# ---------------------------------------------------------
# DIM LOCATIONS
# ---------------------------------------------------------

def test_read_dim_locations_trims_strings(
    spark, tmp_path, monkeypatch
):
    test_path = tmp_path / "silver"

    source_df = spark.createDataFrame(
        [
            (" Warsaw ", 1),
            (" Krakow ", 2)
        ],
        ["city_name", "city_id"]
    )

    source_df.write.parquet(str(test_path))

    monkeypatch.setattr(
        bronze_to_silver,
        "SILVER_LOCATION",
        {"path": str(test_path)}
    )

    result = bronze_to_silver.read_dim_locations(spark)

    rows = result.orderBy("city_id").collect()

    assert rows[0]["city_name"] == "Warsaw"
    assert rows[1]["city_name"] == "Krakow"


def test_read_dim_locations_preserves_non_string_columns(
    spark, tmp_path, monkeypatch
):
    dim_path = tmp_path / "dim_locations"

    data = [
        (1, " Warsaw ", 52.2297)
    ]

    columns = ["city_id", "city", "latitude"]

    df = spark.createDataFrame(data, columns)
    df.write.parquet(str(dim_path))

    monkeypatch.setattr(
        bronze_to_silver,
        "SILVER_LOCATION",
        {"path": str(dim_path)}
    )

    result = bronze_to_silver.read_dim_locations(spark)

    row = result.first()

    assert row["city"] == "Warsaw"
    assert row["latitude"] == 52.2297
    assert row["city_id"] == 1


# ---------------------------------------------------------
# JOIN
# ---------------------------------------------------------

def test_join_fact_with_dim_loc(spark):
    fact_data = [
        (52.2297, 21.0122, "GFS", 10.0),
        (50.0647, 19.9450, "GFS", 12.0),
        (51.0000, 20.0000, "GFS", 8.0),
    ]

    fact_columns = [
        "latitude",
        "longitude",
        "model",
        "temperature"
    ]

    dim_data = [
        (1, 52.2297, 21.0122),
        (2, 50.0647, 19.9450),
    ]

    dim_columns = [
        "city_id",
        "actual_latitude",
        "actual_longitude"
    ]

    df_fact = spark.createDataFrame(
        fact_data, fact_columns
    )

    df_dim = spark.createDataFrame(
        dim_data, dim_columns
    )

    result = bronze_to_silver.join_fact_with_dim_loc(
        df_fact,
        df_dim
    )

    rows = {
        row["temperature"]: row["city_id"]
        for row in result.collect()
    }

    assert rows[8.0] is None
    assert rows[10.0] == 1
    assert rows[12.0] == 2

    assert "latitude" not in result.columns
    assert "longitude" not in result.columns
    assert "city_id" in result.columns


# ---------------------------------------------------------
# TRANSFORM BRONZE TO SILVER
# ---------------------------------------------------------

def test_transform_bronze_to_silver(spark):
    data = [
        (
            1, datetime(2026, 1, 10, 12),
            "GFS", 5.0, datetime(2026, 1, 10, 10)
        ),
        (
            1, datetime(2026, 1, 10, 12),
            "GFS", 8.0, datetime(2026, 1, 10, 12)
        ),
        (
            1, datetime(2026, 1, 10, 12),
            "ECMWF", 7.0, datetime(2026, 1, 10, 11)
        ),
        (
            2, datetime(2026, 1, 10, 12),
            "GFS", 9.0, datetime(2026, 1, 10, 11)
        ),
    ]

    columns = [
        "city_id",
        "timestamp_UTC",
        "model",
        "temperature",
        "ingested_at"
    ]

    df = spark.createDataFrame(data, columns)

    result = bronze_to_silver.transform_bronze_to_silver(df)

    assert result.count() == 3

    assert "year" in result.columns
    assert "month" in result.columns
    assert "row_number" not in result.columns

    rows = result.collect()

    gfs_city_1 = [
        row for row in rows
        if row.city_id == 1 and row.model == "GFS"
    ][0]

    # Zachowujemy najnowszy rekord
    assert gfs_city_1.temperature == 8.0

    assert gfs_city_1.year == 2026
    assert gfs_city_1.month == 1

    assert {
        (row.city_id, row.model)
        for row in rows
    } == {
        (1, "GFS"),
        (1, "ECMWF"),
        (2, "GFS")
    }


# ---------------------------------------------------------
# SAVE SILVER
# ---------------------------------------------------------

@pytest.fixture
def silver_path(tmp_path, monkeypatch):
    fact_path = tmp_path / "fact"

    monkeypatch.setattr(
        bronze_to_silver,
        "SILVER_LOCATION",
        {
            "path": tmp_path,
            "fact": "fact"
        }
    )

    return fact_path


def test_save_silver_first_write(
    spark, silver_path
):
    data = [
        (
            1,
            datetime(2026, 1, 10),
            "GFS",
            5.0,
            datetime(2026, 1, 10, 10)
        )
    ]

    columns = [
        "city_id",
        "timestamp_utc",
        "model",
        "temperature",
        "ingested_at"
    ]

    df = spark.createDataFrame(data, columns)

    bronze_to_silver.save_silver(spark, df)

    result = spark.read.parquet(str(silver_path))

    assert result.count() == 1

    row = result.first()

    assert row["year"] == 2026
    assert row["month"] == 1
    assert row["temperature"] == 5.0

    assert (
        silver_path / "year=2026" / "month=1"
    ).exists()


def test_save_silver_updates_existing_records(
    spark, silver_path
):
    columns = [
        "city_id",
        "timestamp_utc",
        "model",
        "temperature",
        "ingested_at"
    ]

    initial_data = [
        (
            1, datetime(2026, 1, 10),
            "GFS", 5.0, datetime(2026, 1, 10, 10)
        ),
        (
            1, datetime(2026, 1, 11),
            "GFS", 6.0, datetime(2026, 1, 11, 10)
        ),
        (
            1, datetime(2026, 2, 10),
            "GFS", 3.0, datetime(2026, 2, 10, 10)
        ),
    ]

    initial_df = spark.createDataFrame(
        initial_data, columns
    )

    bronze_to_silver.save_silver(spark, initial_df)

    updates = [
        (
            1, datetime(2026, 1, 10),
            "GFS", 8.0, datetime(2026, 1, 10, 12)
        ),
        (
            1, datetime(2026, 1, 12),
            "GFS", 7.0, datetime(2026, 1, 12, 12)
        ),
    ]

    updates_df = spark.createDataFrame(
        updates, columns
    )

    bronze_to_silver.save_silver(spark, updates_df)

    result = spark.read.parquet(str(silver_path))

    actual = {
        (row.timestamp_utc, row.temperature)
        for row in result.collect()
    }

    expected = {
        (datetime(2026, 1, 10), 8.0),
        (datetime(2026, 1, 11), 6.0),
        (datetime(2026, 1, 12), 7.0),
        (datetime(2026, 2, 10), 3.0),
    }

    assert actual == expected
    assert result.count() == 4


def test_save_silver_is_idempotent(
    spark, silver_path
):
    data = [
        (
            1, datetime(2026, 1, 10),
            "GFS", 5.0, datetime(2026, 1, 10, 10)
        ),
        (
            1, datetime(2026, 1, 11),
            "GFS", 6.0, datetime(2026, 1, 11, 10)
        ),
    ]

    columns = [
        "city_id",
        "timestamp_utc",
        "model",
        "temperature",
        "ingested_at"
    ]

    df = spark.createDataFrame(data, columns)

    bronze_to_silver.save_silver(spark, df)
    bronze_to_silver.save_silver(spark, df)

    result = spark.read.parquet(str(silver_path))

    assert result.count() == 2

    keys = result.select(
        "city_id",
        "timestamp_utc",
        "model"
    ).distinct()

    assert keys.count() == 2
