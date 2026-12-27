WITH max_date AS (
    SELECT year, month
    FROM {{ref('fact_weather_monthly')}}
    ORDER BY year DESC, month DESC
    LIMIT 1
)
SELECT *
FROM max_date
WHERE (year, month) >
    (EXTRACT(YEAR FROM CURRENT_DATE)::INT,
    EXTRACT(MONTH FROM CURRENT_DATE)::INT)