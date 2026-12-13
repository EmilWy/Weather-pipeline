CREATE TABLE IF NOT EXISTS gold.dim_city (
    city_id VARCHAR(50) PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL,
    latitude FLOAT NOT NULL,
    longitude FLOAT NOT NULL
);