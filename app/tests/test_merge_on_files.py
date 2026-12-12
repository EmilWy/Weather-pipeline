""" 
import pytest
from unittest.mock import Mock

import weather_pipeline.ingestion.weather_api as source
import weather_pipeline.ingestion.bronze as bronze


@pytest.mark.parametrize(
    "year, month, day, expected_calls",
    [
        (2025, 2, 1, [
            ("open_meteo", 2025, 2)
        ]),
        (2025, 12, 1, [
            ("open_meteo", 2025, 12)
        ]),
        (2025, 1, 1, [
            ("open_meteo", 2025, 1),
            ("open_meteo", 2025)
        ]),
    ]
)

# 1 lutego – merge poprzedniego miesiąca.
# 1 grudnia – merge listopada.
# 1 stycznia – merge grudnia poprzedniego roku oraz merge poprzedniego roku.

def test_source_merge_on_first_day(
    monkeypatch,
    tmp_path,
    year,
    month,
    day,
    expected_calls
):
    merge_mock = Mock(return_value=None)

    monkeypatch.setattr(
        source,
        "merge_prev_folder",
        merge_mock
    )

    monkeypatch.setattr(
        source,
        "create_file_path",
        lambda *args: tmp_path / "weather.json.gz"
    )

    monkeypatch.setattr(
        source,
        "save_json_gzip",
        Mock(return_value=True)
    )

    monkeypatch.setattr(
        source,
        "register_weather_batch",
        Mock()
    )

    monkeypatch.setattr(
        source,
        "set_status_by_source",
        Mock()
    )

    source.save_historical_weather_to_file(
        data=[],
        year=year,
        month=month,
        day=day
    )

    actual_calls = [
        call.args
        for call in merge_mock.call_args_list
    ]

    assert actual_calls == expected_calls

@pytest.mark.parametrize(
    "year, month, day, expected_calls",
    [
        (2025, 2, 1, [
            ("bronze", 2025, 2)
        ]),
        (2025, 12, 1, [
            ("bronze", 2025, 12)
        ]),
        (2025, 1, 1, [
            ("bronze", 2025, 1),
            ("bronze", 2025)
        ]),
    ]
)
def test_bronze_merge_on_first_day(
    monkeypatch,
    tmp_path,
    year,
    month,
    day,
    expected_calls
):
    merge_mock = Mock(return_value=None)

    monkeypatch.setattr(
        bronze,
        "merge_prev_folder",
        merge_mock
    )

    monkeypatch.setattr(
        bronze,
        "create_file_path",
        lambda *args: tmp_path / "weather.parquet"
    )

    monkeypatch.setattr(
        bronze,
        "save_df_parquet",
        Mock(return_value=True)
    )

    monkeypatch.setattr(
        bronze,
        "insert_bronze_path",
        Mock()
    )

    monkeypatch.setattr(
        bronze,
        "set_status_by_source",
        Mock()
    )

    bronze.save_bronze_table(
        df=None,
        year=year,
        month=month,
        day=day
    )

    actual_calls = [
        call.args
        for call in merge_mock.call_args_list
    ]

    assert actual_calls == expected_calls

 """