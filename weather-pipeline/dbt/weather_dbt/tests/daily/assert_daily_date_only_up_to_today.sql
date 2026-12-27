SELECT *
FROM {{ ref('fact_daily') }}
WHERE date > NOW()::date
