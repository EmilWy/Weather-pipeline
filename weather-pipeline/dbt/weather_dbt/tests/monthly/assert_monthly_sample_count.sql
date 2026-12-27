SELECT 
    city,
    year,
    month
FROM {{ref('fact_weather_monthly')}}
WHERE sample_count < 0 OR sample_count > 31