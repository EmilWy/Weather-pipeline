SELECT
    city,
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
FROM {{ source('weather_gold', 'fact_weather_monthly') }}