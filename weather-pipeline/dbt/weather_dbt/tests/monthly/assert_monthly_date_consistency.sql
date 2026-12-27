WITH full_date AS(
	SELECT 
		city,
		year,
		month,
		make_date(year, month, 1) as date
	FROM {{ref('fact_weather_monthly')}}
),
prev_month AS (
	SELECT *,
		LAG(date) OVER(PARTITION BY city ORDER BY year ASC, month ASC) AS prev_date
	FROM full_date
),
date_diff AS(
	SELECT *,
		CASE
		WHEN prev_date is not NULL THEN EXTRACT(MONTH FROM AGE(date, prev_date)) 
		ELSE 1
		END as diff
	FROM prev_month
)

SELECT *
FROM date_diff
WHERE diff != 1