SELECT
    city,
    date,
    COUNT(*) AS record_count
FROM {{ ref('fact_daily') }}
GROUP BY
    city,
    date
HAVING COUNT(*) > 1