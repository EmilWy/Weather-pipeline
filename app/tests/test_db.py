from weather_pipeline.storage.db_control_table import (
    new_batch_insert, 
    delete_batch, 
    set_status_by_bronze,
    deactivate_batch,
    get_bronze_status,
    set_status_by_source,
    get_is_active,
    days_months_for_merge,
    insert_bronze_path
    )
from weather_pipeline.storage.db import get_connection
import pytest

def test_postgres_connection():
    with get_connection() as conn:
        cursor = conn.cursor()
        result = cursor.execute(
            "SELECT 1"
        )
        result = cursor.fetchone()

    assert result == (1,)

@pytest.fixture
def test_batch():
    start_date = "2098-01-01"
    end_date = "2098-12-31"
    folder = "test/open_meteo/weather/year=2098"

    batch_id = new_batch_insert(start_date, end_date, folder,)

    if batch_id is None:
        raise RuntimeError("Test batch already exists")

    yield {
        "batch_id": batch_id,
        "folder": folder,
    }

    delete_batch(batch_id)

@pytest.fixture
def test_bigger_batch():
    day_one_start = day_one_end = "2096-01-01"
    day_two_start = day_two_end = "2096-01-02"
    day_three_start = day_three_end = "2096-02-02"
    folder_one = "test/open_meteo/weather/year=2096/month=1/day=1"
    folder_two = "test/open_meteo/weather/year=2096/month=1/day=2"
    folder_three = "test/open_meteo/weather/year=2096/month=2/day=2"
    first_batch_id = new_batch_insert(day_one_start, day_one_end, folder_one,)
    second_batch_id = new_batch_insert(day_two_start, day_two_end, folder_two,)
    third_batch_id = new_batch_insert(day_three_start, day_three_end, folder_three,)

    if first_batch_id is None or second_batch_id is None or third_batch_id is None:
        raise RuntimeError("Test batch already exists")

    yield {"1batch_id": first_batch_id, "1folder": folder_one, 
         "2batch_id": second_batch_id, "2folder": folder_two,
         "3batch_id": third_batch_id, "3folder": folder_three,}

    delete_batch(first_batch_id)
    delete_batch(second_batch_id)
    delete_batch(third_batch_id)
  
def test_new_batch_insert():
    start = "2097-01-01"
    end = "2097-12-31"
    folder = "test/open_meteo/weather/year=2097"

    batch_id = new_batch_insert(start, end, folder)

    assert batch_id is not None

    delete_batch(batch_id)


def test_duplicate_batch():
    start = "2096-01-01"
    end = "2096-12-31"
    folder = "test/open_meteo/weather/year=2096"

    first_id = new_batch_insert(start, end, folder)
    second_id = new_batch_insert(start, end, folder)

    try:
        assert first_id is not None
        assert second_id is None
    finally:
        delete_batch(first_id)


def test_set_status_by_bronze(test_batch):
    folder = test_batch["folder"]
    bronze_path = "test/bronze/weather/year=2098"
    
    afected = insert_bronze_path(folder, bronze_path)
    
    assert afected == 1
    
    updated_rows = set_status_by_bronze(
        bronze_path,
        "PROCESSED",
    )

    assert updated_rows == 1

    result = get_bronze_status(test_batch["batch_id"])
    assert result == "PROCESSED"

def test_set_status_by_source(test_batch):
    folder = test_batch["folder"]
    updated_rows = set_status_by_source(
        folder,
        "PROCESSED",
    )

    assert updated_rows == 1

    result = get_bronze_status(test_batch["batch_id"])
    assert result == "PROCESSED"

def test_delete_batch():
    batch_id = new_batch_insert(
        "2095-01-01",
        "2095-12-31",
        "test/open_meteo/weather/year=2095",
    )

    assert batch_id is not None

    deleted_rows = delete_batch(batch_id)

    assert deleted_rows == 1

    result = get_bronze_status(batch_id)
    assert result is None

def test_after_merge_deactivation_days(test_bigger_batch):
    batches = days_months_for_merge(2096, 1)
    assert len(batches) == 2
    
    assert get_is_active(test_bigger_batch["1batch_id"]) == True
    assert get_is_active(test_bigger_batch["2batch_id"]) == True
    assert get_is_active(test_bigger_batch["3batch_id"]) == True
    
    for batch in batches:
        rows_affected = deactivate_batch(batch)
        assert rows_affected == 1
    
    assert get_is_active(test_bigger_batch['1batch_id']) == False
    assert get_is_active(test_bigger_batch['2batch_id']) == False
    assert get_is_active(test_bigger_batch['3batch_id']) == True

def test_after_merge_deactivation_months(test_bigger_batch):
    batches = days_months_for_merge(2096)
    assert len(batches) == 3
    
    assert get_is_active(test_bigger_batch["1batch_id"]) == True
    assert get_is_active(test_bigger_batch["2batch_id"]) == True
    assert get_is_active(test_bigger_batch["3batch_id"]) == True
    
    for batch in batches:
        rows_affected = deactivate_batch(batch)
        assert rows_affected == 1
    
    assert get_is_active(test_bigger_batch['1batch_id']) == False
    assert get_is_active(test_bigger_batch['2batch_id']) == False
    assert get_is_active(test_bigger_batch['3batch_id']) == False
