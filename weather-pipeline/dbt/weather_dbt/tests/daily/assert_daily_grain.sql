SELECT
    city,
    date,
    COUNT(*) AS record_count
FROM {{ ref('stg_fact_daily') }}
GROUP BY
    city,
    date
HAVING COUNT(*) > 1