SELECT
    city,
    year,
    month,
    COUNT(*) AS record_count
FROM {{ ref('fact_weather_monthly') }}
GROUP BY
    city,
    year,
    month
HAVING COUNT(*) > 1