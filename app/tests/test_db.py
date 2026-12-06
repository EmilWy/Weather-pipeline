from weather_pipeline.storage.db import get_connection, new_batch_insert, delete_batch, finished_processing
from datetime import date

def test_postgres_connection():
    with get_connection() as conn:
        cursor = conn.cursor()
        result = cursor.execute(
            "SELECT 1"
        )
        result = cursor.fetchone()

    assert result == (1,)

