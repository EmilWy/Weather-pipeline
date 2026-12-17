from weather_pipeline.storage.db import get_connection

def publish_daily_to_gold(cursor, load_id: str):
    cursor.execute(
        """
        INSERT INTO gold.fact_weather_daily (
            city_id,
            date,
            temperature_avg,
            temperature_min,
            temperature_max,
            humidity_avg,
            humidity_min,
            humidity_max,
            precipitation_sum,
            wind_speed_avg,
            wind_speed_min,
            wind_speed_max,
            sample_count
        )
        SELECT
            city_id,
            date,
            temperature_avg,
            temperature_min,
            temperature_max,
            humidity_avg,
            humidity_min,
            humidity_max,
            precipitation_sum,
            wind_speed_avg,
            wind_speed_min,
            wind_speed_max,
            sample_count
        FROM staging.stg_weather_daily
        WHERE load_id = %s

        ON CONFLICT (city_id, date)
        DO UPDATE SET
            temperature_avg = EXCLUDED.temperature_avg,
            temperature_min = EXCLUDED.temperature_min,
            temperature_max = EXCLUDED.temperature_max,
            humidity_avg = EXCLUDED.humidity_avg,
            humidity_min = EXCLUDED.humidity_min,
            humidity_max = EXCLUDED.humidity_max,
            precipitation_sum = EXCLUDED.precipitation_sum,
            wind_speed_avg = EXCLUDED.wind_speed_avg,
            wind_speed_min = EXCLUDED.wind_speed_min,
            wind_speed_max = EXCLUDED.wind_speed_max,
            sample_count = EXCLUDED.sample_count;
        """,
        (load_id,)
    )

    cursor.execute(
        """
        DELETE FROM staging.stg_weather_daily
        WHERE load_id = %s
        """,
        (load_id,)
    )


def publish_monthly_to_gold(cursor, load_id: str):
    cursor.execute(
        """
        INSERT INTO gold.fact_weather_monthly (
            city_id,
            year,
            month,
            temperature_avg,
            temperature_min,
            temperature_max,
            humidity_avg,
            humidity_min,
            humidity_max,
            precipitation_sum,
            wind_speed_avg,
            wind_speed_min,
            wind_speed_max,
            sample_count
        )
        SELECT
            city_id,
            year,
            month,
            temperature_avg,
            temperature_min,
            temperature_max,
            humidity_avg,
            humidity_min,
            humidity_max,
            precipitation_sum,
            wind_speed_avg,
            wind_speed_min,
            wind_speed_max,
            sample_count
        FROM staging.stg_weather_monthly
        WHERE load_id = %s

        ON CONFLICT (city_id, year, month)
        DO UPDATE SET
            temperature_avg = EXCLUDED.temperature_avg,
            temperature_min = EXCLUDED.temperature_min,
            temperature_max = EXCLUDED.temperature_max,
            humidity_avg = EXCLUDED.humidity_avg,
            humidity_min = EXCLUDED.humidity_min,
            humidity_max = EXCLUDED.humidity_max,
            precipitation_sum = EXCLUDED.precipitation_sum,
            wind_speed_avg = EXCLUDED.wind_speed_avg,
            wind_speed_min = EXCLUDED.wind_speed_min,
            wind_speed_max = EXCLUDED.wind_speed_max,
            sample_count = EXCLUDED.sample_count;
        """,
        (load_id,)
    )

    cursor.execute(
        """
        DELETE FROM staging.stg_weather_monthly
        WHERE load_id = %s
        """,
        (load_id,)
    )
    
def check_if_city_table_empty() -> bool:
    query = """
        SELECT EXISTS (
            SELECT 1
            FROM gold.dim_city
        )
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return not cursor.fetchone()[0]
