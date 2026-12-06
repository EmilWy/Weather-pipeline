CREATE SCHEMA IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.control_table (
    batch_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    data_source VARCHAR(50) NOT NULL DEFAULT 'open_meteo',

    start_date DATE NOT NULL,
    end_date DATE NOT NULL,

    ingestion_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    silver_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    bronze_path TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ingested_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,

    CONSTRAINT unique_batch
        UNIQUE (start_date, end_date)

    CONSTRAINT valid_date_range CHECK (end_date >= start_date)
);