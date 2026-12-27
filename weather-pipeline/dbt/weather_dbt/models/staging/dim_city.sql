SELECT
    city_id,
    city,
    country,
    latitude,
    longitude
FROM {{ source('weather_gold', 'dim_city') }}