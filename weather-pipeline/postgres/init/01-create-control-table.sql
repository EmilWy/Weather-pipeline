CREATE SCHEMA IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.control_table (
    batch_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    data_source VARCHAR(50) NOT NULL DEFAULT 'open_meteo',

    start_date DATE NOT NULL,
    end_date DATE NOT NULL,

    ingestion_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    silver_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    source_path TEXT,
    bronze_path TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW() AT TIME ZONE 'Europe/Warsaw',
    ingested_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,

    is_active BOOLEAN DEFAULT TRUE,

    error_mss TEXT,
 
    CONSTRAINT unique_batch
        UNIQUE (data_source, start_date, end_date)

    CONSTRAINT ingestion_status
        CHECK (ingestion_status in ('PENDING', 'PROCESSING', 'PROCESSED', 'FAILED'))

    CONSTRAINT silver_status
        CHECK (silver_status in ('PENDING', 'PROCESSING', 'PROCESSED', 'FAILED'))

    CONSTRAINT valid_date_range 
        CHECK (end_date >= start_date)
);