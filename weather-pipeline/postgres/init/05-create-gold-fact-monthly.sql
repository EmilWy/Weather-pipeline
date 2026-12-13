CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.fact_weather_monthly (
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

    PRIMARY KEY (city_id, year, month),

    CHECK (
        month BETWEEN 1 AND 12
    )
);