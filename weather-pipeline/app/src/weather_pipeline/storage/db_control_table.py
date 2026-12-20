from dotenv import load_dotenv
from typing import Literal
from pathlib import Path
load_dotenv()
from weather_pipeline.storage.db import get_connection

def new_batch_insert(s_date:str, e_date:str, folder_l:str)->int:
    query = '''
    INSERT INTO weather.control_table(
        start_date,
        end_date,
        ingestion_status,
        silver_status,
        source_path,
        ingested_at
    )
    VALUES(%s, %s, 'PROCESSING', 'PENDING', %s, NOW())
    ON CONFLICT (data_source, start_date, end_date)
    DO NOTHING
    RETURNING batch_id;
    '''
    with get_connection() as conn:
        cursor = conn.cursor()
        folder_str = str(folder_l)
        result = cursor.execute(query, (s_date, e_date, folder_str))
        result = cursor.fetchone()
    return result[0] if result else None

def insert_bronze_path(source_path:str, bronze_path:str)->int:
    query = '''
        UPDATE weather.control_table
        SET bronze_path = %s
        WHERE source_path = %s
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            source, bronze = str(source_path), str(bronze_path)
            cursor.execute(query, (bronze, source))
            return cursor.rowcount 
    

def check_latest_ingestion():
    query = '''
    SELECT end_date
    FROM weather.control_table
    ORDER BY end_date DESC
    LIMIT 1
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query=query)
            result = cursor.fetchone()
            return result[0] if result else None

def set_status_by_bronze(bronze_path: str, result: Literal['PROCESSED', 'FAILED'])->int:
    query = """
        UPDATE weather.control_table
        SET ingestion_status = %s
        WHERE bronze_path = %s
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            folder_str = str(bronze_path)
            cursor.execute(query, (result, folder_str))
            return cursor.rowcount

def set_status_by_source(source_path: str, result: Literal['PROCESSING', 'PROCESSED', 'FAILED'])->int:
    query = """
        UPDATE weather.control_table
        SET ingestion_status = %s
        WHERE source_path = %s
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            folder_str = str(source_path)
            cursor.execute(query, (result, folder_str))
            return cursor.rowcount

def delete_batch(batch: int)->int:
    query = """
        DELETE FROM weather.control_table
        WHERE batch_id = %s;
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            return cursor.rowcount
    
def deactivate_batch(batch:str)->int:
    query = '''
        UPDATE weather.control_table
        SET is_active = False
        WHERE batch_id = %s
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            return cursor.rowcount

def days_months_for_merge(year:int, month:int=None)->list[tuple[any, ...]]:
    merge_by = 'month' if month is not None else 'year'
    date_for_merge = f'{year}'+(f'-{month}-01' if month else '-01-01')
    query = '''
    SELECT batch_id
    FROM weather.control_table
    WHERE DATE_TRUNC(%s, start_date) = %s
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                query,
                (merge_by, (date_for_merge,))
            )
            return cursor.fetchall()
    
def get_bronze_status(batch:int)->str:
    query = """
        SELECT ingestion_status
        FROM weather.control_table
        WHERE batch_id = %s
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            result = cursor.fetchone()
            return result[0] if result else None
    
def get_is_active(batch:int)->bool:
    query = """
        SELECT is_active
        FROM weather.control_table
        WHERE batch_id = %s
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            result = cursor.fetchone()
            return result[0] if result else None

def deactivate_whole_batch_based_on_folder_name(path:Path)->int:
    query = '''
        UPDATE weather.control_table
        SET is_active = False
        WHERE source_path LIKE CONCAT(%s,'%%') OR
        bronze_path LIKE CONCAT(%s,'%%')
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (str(path), str(path),))
            return cursor.rowcount
        
def get_bronze_files_to_transform_to_silver()->list[tuple[Path]] | None:
    query = '''
    SELECT bronze_path
    FROM weather.control_table
    WHERE ingestion_status = 'PROCESSED'
    AND silver_status = 'PENDING'
    AND is_active = true
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query=query)
            rows = cursor.fetchall()
            return [Path(row[0]) for row in rows] if rows else None

def set_silver_status_as(paths: list[Path], status: Literal["PROCESSED", "FAILED"], error: str = None) -> int:
    if not paths:
        return 0
    placeholders = ", ".join(["%s"] * len(paths))

    query = f'''
        UPDATE weather.control_table
        SET
            silver_status = %s,
            error_mss = %s,
            processed_at = CASE
                WHEN %s = 'PROCESSED' THEN NOW()
                ELSE NULL
            END
        WHERE bronze_path IN ({placeholders})
    '''

    params = (status, error, status, *[str(path) for path in paths])

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.rowcount