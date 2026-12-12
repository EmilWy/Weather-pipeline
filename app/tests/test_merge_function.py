""" 
import calendar
import gzip
import json

import pandas as pd
import pytest

import weather_pipeline.ingestion.bronze as wp_bronze
import weather_pipeline.ingestion.weather_api as wp_api
import weather_pipeline.files_config.files_locations as wp_path_config
import weather_pipeline.utility.merge_files as wp_merge
import weather_pipeline.storage.db as connection
import weather_pipeline.storage.db_control_table as wp_db_control


# --------------------------------------------------
# Fixtures
# --------------------------------------------------

@pytest.fixture
def project_dir(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    monkeypatch.setitem(
        wp_path_config.BRONZE_LOCATION,
        "Path",
        tmp_path / "data/bronze/initial_load",
    )

    return tmp_path


@pytest.fixture(autouse=True)
def mock_database(monkeypatch):
    executed_queries = []
    connection_calls = []

    class MockCursor:
        rowcount = 0

        def execute(self, query, params=None):
            executed_queries.append((query, params))

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class MockConnection:
        def cursor(self):
            return MockCursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def commit(self):
            pass

        def rollback(self):
            pass

    def mock_get_connection():
        connection_calls.append(True)
        return MockConnection()

    # Mockujemy funkcję w miejscu jej użycia.
    monkeypatch.setattr(
        connection,
        "get_connection",
        mock_get_connection,
    )

    monkeypatch.setattr(
        wp_db_control,
        "get_connection",
        mock_get_connection,
    )

    monkeypatch.setattr(
        wp_merge,
        "get_connection",
        mock_get_connection,
        raising=False,
    )

    return {
        "queries": executed_queries,
        "connections": connection_calls,
    }


# --------------------------------------------------
# Helpers
# --------------------------------------------------

def create_json_gz(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)

    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(data, f)


def create_parquet(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(data).to_parquet(path, index=False)


def create_complete_month(base, year, month, filename, create_file):
    days = calendar.monthrange(year, month)[1]

    for day in range(1, days + 1):
        create_file(
            base / f"day={day:02d}" / filename,
            {"temperature": [day]},
        )


def create_complete_year(base, filename, create_file):
    for month in range(1, 13):
        create_file(
            base / f"month={month:02d}" / filename,
            {"temperature": [month]},
        )


# --------------------------------------------------
# 1. Bronze: dni -> miesiąc
# --------------------------------------------------

def test_merge_bronze_days_into_month(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_complete_month(
        base, 2024, 12, "weather.parquet", create_parquet
    )

    data, year, month = wp_merge.merge_prev_folder(
        "bronze", 2025, 1
    )

    assert (year, month) == (2024, 12)
    assert len(data) == 31
    assert data["temperature"].tolist() == list(range(1, 32))


# --------------------------------------------------
# 2. RAW: dni -> miesiąc
# --------------------------------------------------

def test_merge_raw_days_into_month(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/open_meteo/historical/year=2024/month=12"
    )

    for day in range(1, 32):
        create_json_gz(
            base / f"day={day:02d}/response.json.gz",
            [{"day": day}],
        )

    data, year, month = wp_merge.merge_prev_folder(
        "open_meteo", 2025, 1
    )

    assert (year, month) == (2024, 12)
    assert len(data) == 31


# --------------------------------------------------
# 3. Bronze: miesiące -> rok
# --------------------------------------------------

def test_merge_bronze_months_into_year(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024"
    )

    create_complete_year(base, "weather.parquet", create_parquet)
    
    data, year, month = wp_merge.merge_prev_folder(
        "bronze", 2025
    )

    assert year == 2024
    assert month is None
    assert len(data) == 12
    assert data["temperature"].tolist() == list(range(1, 13))


# --------------------------------------------------
# 4. RAW: miesiące -> rok
# --------------------------------------------------

def test_merge_raw_months_into_year(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/open_meteo/historical/year=2024"
    )

    for month in range(1, 13):
        create_json_gz(
            base / f"month={month:02d}/response.json.gz",
            [{"month": month}],
        )

    data, year, month = wp_merge.merge_prev_folder(
        "open_meteo", 2025
    )

    assert year == 2024
    assert month is None
    assert len(data) == 12


# --------------------------------------------------
# 5. Niekompletny miesiąc
# --------------------------------------------------

def test_incomplete_month_is_deleted(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_parquet(
        base / "day=30/weather.parquet",
        {"temperature": [1]},
    )

    create_parquet(
        base / "day=31/weather.parquet",
        {"temperature": [2]},
    )

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        lambda *args, **kwargs: pytest.fail(
            "Incomplete month should not be merged"
        ),
    )

    wp_merge.merge_prev_folder("bronze", 2025, 1)

    assert not base.exists()


# --------------------------------------------------
# 6. Niekompletny rok
# --------------------------------------------------

def test_incomplete_year_is_deleted(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024"
    )

    create_parquet(
        base / "month=01/weather.parquet",
        {"temperature": [1]},
    )

    create_parquet(
        base / "month=02/weather.parquet",
        {"temperature": [2]},
    )

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        lambda *args, **kwargs: pytest.fail(
            "Incomplete year should not be merged"
        ),
    )

    wp_merge.merge_prev_folder("bronze", 2025)

    assert not base.exists()


# --------------------------------------------------
# 7. Brak scalania przy jednym pliku
# --------------------------------------------------

def test_no_merge_when_only_one_file(project_dir, monkeypatch):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_parquet(
        base / "day=31/weather.parquet",
        {"temperature": [5]},
    )

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        lambda *args, **kwargs: pytest.fail(
            "Save should not be called"
        ),
    )

    wp_merge.merge_prev_folder("bronze", 2025, 1)


# --------------------------------------------------
# 8. Brak katalogu
# --------------------------------------------------

@pytest.mark.parametrize(
    "source",
    ["bronze", "open_meteo"],
)
def test_missing_directory(project_dir, source):
    result = wp_merge.merge_prev_folder(source, 2025, 1)

    assert result is None


# --------------------------------------------------
# 9. Nieprawidłowe źródło
# --------------------------------------------------

def test_invalid_source(project_dir):
    with pytest.raises(ValueError):
        wp_merge.merge_prev_folder("invalid", 2025, 1)


# --------------------------------------------------
# 10. Ponowne uruchomienie scalania
# --------------------------------------------------

def test_merge_is_not_repeated_after_consolidation(
    project_dir,
    monkeypatch,
):
    base = (
        project_dir
        / "data/bronze/initial_load/year=2024/month=12"
    )

    create_parquet(
        base / "weather.parquet",
        {"temperature": [1, 2, 3, 4]},
    )

    monkeypatch.setattr(
        wp_bronze,
        "save_bronze_table",
        lambda *args, **kwargs: pytest.fail(
            "Already consolidated"
        ),
    )

    wp_merge.merge_prev_folder("bronze", 2025, 1)


# --------------------------------------------------
# 11. Dezaktywacja batcha - mock bazy danych
# --------------------------------------------------

def test_deactivate_batch_uses_mock_database(
    project_dir,
    mock_database,
):
    path = project_dir / "data/bronze/year=2024"

    wp_db_control.deactivate_whole_batch_based_on_folder_name(path)

    assert len(mock_database["connections"]) == 1
    assert len(mock_database["queries"]) == 1

    query, params = mock_database["queries"][0]

    assert "UPDATE weather.control_table" in query
    assert params == (str(path), str(path))


# --------------------------------------------------
# 12. Pierwszy stycznia - oba scalenia
# --------------------------------------------------

def test_january_first_triggers_both_merges(
    project_dir,
    monkeypatch,
):
    calls = []

    def mock_merge(source, year, month=None):
        calls.append((source, year, month))

    monkeypatch.setattr(
        wp_merge,
        "merge_prev_folder",
        mock_merge,
    )

    # Uzupełnij wywołanie funkcji z projektu,
    # która uruchamia oba scalenia pierwszego stycznia.
    #
    # Przykładowo:
    # wp_merge.twoja_funkcja("bronze", 2025, 1)

    # Oczekiwany rezultat:
    # assert calls == [
    #     ("bronze", 2024, 12),
    #     ("bronze", 2024, None),
    # ]
 """