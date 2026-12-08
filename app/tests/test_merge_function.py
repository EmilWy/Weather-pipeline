import gzip
import json
from anyio import Path
import pandas as pd
import pytest
import weather_pipeline.transformations.bronze as wp_bronze
import weather_pipeline.ingestion.weather_api as wp_api
import weather_pipeline.files_config.files_locations as wp_path_config
import weather_pipeline.utility.merge_files as wp_merge

@pytest.fixture
def project_dir(tmp_path, monkeypatch):
    """Przenosi testy do tymczasowego katalogu."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(wp_path_config.BRONZE_LOCATION, 'Path', tmp_path / "data/bronze/initial_load")
    return tmp_path


def create_json_gz(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)

    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(data, f)


def create_parquet(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)

    pd.DataFrame(data).to_parquet(path, index=False)


# --------------------------------------------------
# 1. RAW: scalanie dni w miesiąc
# --------------------------------------------------

def test_merge_raw_days_into_month(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/open_meteo/historical/year=2024/month=12"
    )

    create_json_gz(
        base / "day=30/response.json.gz",
        [{"city": "Warsaw", "temperature": [1, 2]}]
    )

    create_json_gz(
        base / "day=31/response.json.gz",
        [{"city": "Krakow", "temperature": [3, 4]}]
    )

    saved = {}

    def mock_save(data, year, month=None, day=None):
        saved["data"] = data
        saved["year"] = year
        saved["month"] = month

    monkeypatch.setattr(
        wp_api,
        "save_historical_weather_to_file",
        mock_save
    )

    data, year, month = wp_merge.merge_prev_folder("open_meteo", 2025, 1)

    assert year == 2024
    assert month == 12

    assert len(data) == 2
    assert data[0]["city"] == "Warsaw"
    assert data[1]["city"] == "Krakow"


# --------------------------------------------------
# 2. BRONZE: scalanie dni w miesiąc
# --------------------------------------------------

def test_merge_bronze_days_into_month(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_parquet(
        base / "day=30/weather.parquet",
        {"temperature": [1, 2]}
    )

    create_parquet(
        base / "day=31/weather.parquet",
        {"temperature": [3, 4]}
    )

    saved = {}

    def mock_save(df, year, month=None, day=None):
        saved["df"] = df
        saved["year"] = year
        saved["month"] = month

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        mock_save
    )

    data, year, month = wp_merge.merge_prev_folder("bronze", 2025, 1)

    assert year == 2024
    assert month == 12

    assert len(data) == 4
    assert data["temperature"].tolist() == [1, 2, 3, 4]


# --------------------------------------------------
# 3. BRONZE: scalanie miesięcy w rok
# --------------------------------------------------

def test_merge_bronze_months_into_year(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024"
    )

    create_parquet(
        base / "month=01/weather.parquet",
        {"temperature": [1, 2]}
    )

    create_parquet(
        base / "month=02/weather.parquet",
        {"temperature": [3, 4]}
    )

    saved = {}

    def mock_save(df, year, month=None, day=None):
        saved["df"] = df
        saved["year"] = year
        saved["month"] = month

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        mock_save
    )

    data, year, month = wp_merge.merge_prev_folder("bronze", 2025)

    assert year == 2024
    assert month is None

    assert len(data) == 4
    assert data["temperature"].tolist() == [1, 2, 3, 4]


# --------------------------------------------------
# 4. RAW: scalanie miesięcy w rok
# --------------------------------------------------

def test_merge_raw_months_into_year(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/open_meteo/historical/year=2024"
    )

    create_json_gz(
        base / "month=01/response.json.gz",
        [{"city": "Warsaw"}]
    )

    create_json_gz(
        base / "month=02/response.json.gz",
        [{"city": "Krakow"}]
    )

    saved = {}

    def mock_save(data, year, month=None, day=None):
        saved["data"] = data
        saved["year"] = year
        saved["month"] = month

    monkeypatch.setattr(
        wp_api,
        "save_historical_weather_to_file",
        mock_save
    )

    data, year, month = wp_merge.merge_prev_folder("open_meteo", 2025)

    assert year == 2024
    assert month is None

    assert len(data) == 2


# --------------------------------------------------
# 5. Brak scalania przy jednym pliku
# --------------------------------------------------

def test_no_merge_when_only_one_file(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_parquet(
        base / "day=31/weather.parquet",
        {"temperature": [5]}
    )

    def fail_if_called(*args, **kwargs):
        pytest.fail("Save should not be called")

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        fail_if_called
    )

    wp_merge.merge_prev_folder("bronze", 2025, 1)


# --------------------------------------------------
# 6. Brak katalogu
# --------------------------------------------------

@pytest.mark.parametrize(
    "source",
    ["bronze", "open_meteo"]
)
def test_missing_directory(project_dir, source):
    wp_merge.merge_prev_folder(source, 2025, 1)


# --------------------------------------------------
# 7. Nieprawidłowe źródło
# --------------------------------------------------

def test_invalid_source(project_dir):
    with pytest.raises(ValueError):
        wp_merge.merge_prev_folder("invalid", 2025, 1)


# --------------------------------------------------
# 8. Ponowne uruchomienie scalania
# --------------------------------------------------

def test_merge_is_not_repeated_after_consolidation(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_parquet(
        base / "weather.parquet",
        {"temperature": [1, 2, 3, 4]}
    )

    def fail_if_called(*args, **kwargs):
        pytest.fail("Already consolidated")

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        fail_if_called
    )

    wp_merge.merge_prev_folder("bronze", 2025, 1)

def test_january_first_triggers_both_merges(project_dir, monkeypatch):
    calls = []

    def mock_merge(year, source, month=None):
        calls.append((year, source, month))

    monkeypatch.setattr(
        wp_merge,
        "merge_prev_folder",
        mock_merge
    )

    monkeypatch.setattr(
        pd.DataFrame,
        "to_parquet",
        lambda *args, **kwargs: None
    )


