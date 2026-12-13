CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.stg_weather_daily (
    load_id VARCHAR(50) NOT NULL,
    
    city_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,

    temperature_avg FLOAT,
    temperature_min FLOAT,
    temperature_max FLOAT,

    humidity_avg FLOAT,
    humidity_min FLOAT,
    humidity_max FLOAT,

    precipitation_sum FLOAT,

    wind_speed_avg FLOAT,
    wind_speed_min FLOAT,
    wind_speed_max FLOAT,

    sample_count FLOAT NOT NULL,

    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stg_daily_load_id
ON staging.stg_weather_daily(load_id);


CREATE TABLE IF NOT EXISTS staging.stg_weather_monthly (
    load_id VARCHAR(50) NOT NULL,

    city_id VARCHAR(50) NOT NULL,
    year SMALLINT NOT NULL,
    month SMALLINT NOT NULL,

    temperature_avg FLOAT,
    temperature_min FLOAT,
    temperature_max FLOAT,

    humidity_avg FLOAT,
    humidity_min FLOAT,
    humidity_max FLOAT,

    precipitation_sum FLOAT,

    wind_speed_avg FLOAT,
    wind_speed_min FLOAT,
    wind_speed_max FLOAT,

    sample_count FLOAT NOT NULL,

    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (month BETWEEN 1 AND 12)
);

CREATE INDEX IF NOT EXISTS idx_stg_monthly_load_id
ON staging.stg_weather_monthly(load_id);