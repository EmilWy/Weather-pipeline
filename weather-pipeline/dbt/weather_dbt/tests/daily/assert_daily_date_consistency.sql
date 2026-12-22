WITH yesterday AS (
    SELECT 
        city,
        date,
        LAG(date) OVER(PARTITION BY city ORDER BY date ASC) AS yst
    FROM  {{ ref('stg_fact_daily') }}
),

date_difference AS (
    SELECT 
        city,
        date,
        yst,
        CASE
        WHEN yst is NULL THEN 1
        ELSE date - yst 
        END AS diff
    FROM yesterday
)

SELECT 
	date
FROM date_difference
WHERE diff != 1