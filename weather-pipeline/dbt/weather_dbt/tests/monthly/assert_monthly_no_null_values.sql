SELECT 
    city, 
    year, 
    month
FROM {{ref('fact_weather_monthly')}}
WHERE temperature_avg IS NULL
   OR temperature_min IS NULL
   OR temperature_max IS NULL
   OR humidity_avg IS NULL
   OR humidity_min IS NULL
   OR humidity_max IS NULL
   OR precipitation_sum IS NULL
   OR wind_speed_avg IS NULL
   OR wind_speed_min IS NULL
   OR wind_speed_max IS NULL