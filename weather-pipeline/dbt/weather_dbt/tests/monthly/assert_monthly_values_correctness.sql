SELECT 
    date
FROM {{ref('fact_weather_monthly')}}
WHERE temperature_avg < temperature_min
   OR temperature_avg > temperature_max
   OR humidity_avg < humidity_min 
   OR humidity_avg > humidity_max
   OR precipitation_sum < 0
   OR wind_speed_avg < wind_speed_min
   OR wind_speed_avg > wind_speed_max