import pytest
import json
import gzip
import pandas as pd

from pathlib import Path
from unittest.mock import Mock

import weather_pipeline.transformations.bronze as wp_bronze
import weather_pipeline.files_config.files_locations as wp_path_config


@pytest.fixture
def historical_data():
    return [
        {
            "latitude": 52.23,
            "longitude": 21.01,
            "hourly": {
                "time": [
                    "2001-01-01T00:00",
                    "2001-01-01T01:00",
                ],
                "temperature_2m": [2.5, 3.0],
                "relative_humidity_2m": [80, 85],
                "precipitation": [0.0, 0.2],
                "wind_speed_10m": [10.5, 12.0],
            },
            "hourly_units": {
                "temperature_2m": "°C",
                "relative_humidity_2m": "%",
                "precipitation": "mm",
                "wind_speed_10m": "km/h",
            },
        }
    ]


@pytest.mark.parametrize(
    "year, month, day, expected_path",
    [
        (2001, None, None, "year=2001/response.json.gz"),
        (2001, 1, None, "year=2001/month=01/response.json.gz"),
        (2001, 1, 2, "year=2001/month=01/day=02/response.json.gz"),
    ],
)
def test_load_historical_data(
    tmp_path,
    monkeypatch,
    historical_data,
    year,
    month,
    day,
    expected_path,
):
    source_dir = tmp_path / expected_path
    source_dir.parent.mkdir(parents=True, exist_ok=True)

    with gzip.open(source_dir, "wt", encoding="utf-8") as file:
        json.dump(historical_data, file)

    monkeypatch.setitem(wp_path_config.SOURCE_LOCATION, "Path", tmp_path)

    result_data = wp_bronze.load_historical_data(
        year, month, day
    )

    assert result_data == historical_data


def test_load_historical_data_file_not_found(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setitem(wp_path_config.SOURCE_LOCATION, "Path", tmp_path)

    with pytest.raises(FileNotFoundError):
        wp_bronze.load_historical_data(2099)


def test_transform_historical_data(historical_data):

    df = wp_bronze.transform_historical_data(
        historical_data,
        year=2001,
    )

    assert isinstance(df, pd.DataFrame)

    assert len(df) == 2

    expected_columns = [
        "timestamp_UTC",
        "temperature_2m",
        "temperature_2m_unit",
        "relative_humidity_2m",
        "relative_humidity_2m_unit",
        "precipitation",
        "precipitation_unit",
        "wind_speed_10m",
        "wind_speed_10m_unit",
        "latitude",
        "longitude",
        "year",
        "source",
        "model",
        "hash",
        "batch_id",
        "ingested_at",
    ]

    assert list(df.columns) == expected_columns

    assert df["temperature_2m"].tolist() == [2.5, 3.0]

    assert df["relative_humidity_2m"].tolist() == [80, 85]

    assert df["precipitation"].tolist() == [0.0, 0.2]

    assert df["wind_speed_10m"].tolist() == [10.5, 12.0]

    assert df["year"].unique().tolist() == [2001]

    assert df["source"].unique().tolist() == ["open_meteo"]

    assert df["model"].unique().tolist() == ["era5"]

    assert df["batch_id"].unique().tolist() == ["load_2001"]

    assert df["hash"].notna().all()

    assert df["latitude"].unique().tolist() == [52.23]

    assert df["longitude"].unique().tolist() == [21.01]

    assert df["ingested_at"].dt.tz is not None


@pytest.mark.parametrize(
    "month, day, expected_batch_id",
    [
        (None, None, "load_2001"),
        (1, None, "load_200101"),
        (1, 2, "load_20010102"),
        (2, 2, "load_20010202"),
    ],
)
def test_transform_batch_id(
    historical_data,
    month,
    day,
    expected_batch_id,
):

    df = wp_bronze.transform_historical_data(
        historical_data,
        year=2001,
        month=month,
        day=day,
    )

    assert df["batch_id"].unique().tolist() == [expected_batch_id]


@pytest.mark.parametrize(
    "year, month, expected_path",
    [
        (2001, None, "year=2001/weather.parquet"),
        (2001, 1, "year=2001/month=01/weather.parquet"),
    ],
)
def test_save_bronze_table(
    tmp_path,
    monkeypatch,
    historical_data,
    year,
    month,
    expected_path,
):
    monkeypatch.setitem(wp_path_config.BRONZE_LOCATION, "Path", tmp_path,)

    df = wp_bronze.transform_historical_data(
        historical_data,
        year,
        month,
    )

    wp_bronze.save_bronze_table(
        df,
        year,
        month,
    )

    output_file = tmp_path / expected_path

    assert output_file.exists()

    saved_df = pd.read_parquet(output_file)

    assert len(saved_df) == len(df)

    pd.testing.assert_frame_equal(
        saved_df,
        df,
    )


def test_process_historical_year(
    monkeypatch,
    historical_data,
):

    load_mock = Mock(
        return_value=(historical_data)
    )

    transform_mock = Mock(
        return_value=pd.DataFrame({"temperature_2m": [2.5]})
    )

    save_mock = Mock()

    finished_mock = Mock()

    monkeypatch.setattr(
        wp_bronze,
        "load_historical_data",
        load_mock,
    )

    monkeypatch.setattr(
        wp_bronze,
        "transform_historical_data",
        transform_mock,
    )

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        save_mock,
    )

    monkeypatch.setattr(
        wp_bronze,
        "set_status_by_source",
        finished_mock,
    )

    wp_bronze.process_historical_year(2001)

    load_mock.assert_called_once_with(2001)

    transform_mock.assert_called_once_with(
        historical_data,
        2001,
    )

    save_mock.assert_called_once_with(
        transform_mock.return_value,
        2001,
    )


def test_process_historical_year_transform_error(
    monkeypatch,
    historical_data,
):
    source_dir = Path("data/open_meteo/historical/year=2001")

    monkeypatch.setattr(
        wp_bronze,
        "load_historical_data",
        Mock(return_value=(source_dir, historical_data)),
    )

    monkeypatch.setattr(
        wp_bronze,
        "transform_historical_data",
        Mock(side_effect=ValueError("Invalid weather data")),
    )

    finished_mock = Mock()

    monkeypatch.setattr(
        wp_bronze,
        "set_status_by_source",
        finished_mock,
    )

    with pytest.raises(ValueError, match="Invalid weather data"):
        wp_bronze.process_historical_year(2001)

    finished_mock.assert_not_called()
