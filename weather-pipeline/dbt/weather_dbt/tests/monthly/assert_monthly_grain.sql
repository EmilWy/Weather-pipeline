SELECT
    city,
    year,
    month,
    COUNT(*) AS record_count
FROM {{ ref('stg_fact_monthly') }}
GROUP BY
    city,
    year,
    month
HAVING COUNT(*) > 1