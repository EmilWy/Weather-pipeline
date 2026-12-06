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
    ON CONFLICT (start_date, end_date)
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
    
def delete_batch(batch: int):
    query = """
        DELETE FROM weather.control_table
        WHERE batch_id = %s;
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (batch,))
            return cursor.rowcount
    

    