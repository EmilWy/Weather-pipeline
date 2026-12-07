import os
import psycopg2
from dotenv import load_dotenv
load_dotenv()

def get_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=os.getenv("DB_PORT", "5433"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
    )
    
    
def new_batch_insert(s_date:str, e_date:str, folder_l:str):
    query = '''
    INSERT INTO weather.control_table(
        start_date,
        end_date,
        ingestion_status,
        silver_status,
        bronze_path,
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

def finished_processing(folder_l: str, result: str):
    query = """
        UPDATE weather.control_table
        SET ingestion_status = %s
        WHERE bronze_path = %s
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            folder_str = str(folder_l)
            cursor.execute(query, (result, folder_str))
            return cursor.rowcount
    
def delete_batch(batch: int):
    query = """
        DELETE FROM weather.control_table
        WHERE batch_id = %s;
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            return cursor.rowcount
    
def deactivate_batch(batch:str):
    query = '''
    UPDATE weather.control_table
    SET is_active = False
    WHERE batch_id = %s
    '''
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            return cursor.rowcount

def days_months_for_merge(year:int, month:int=None):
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
    
def get_bronze_status(batch:int):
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
    
def get_is_active(batch:int):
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