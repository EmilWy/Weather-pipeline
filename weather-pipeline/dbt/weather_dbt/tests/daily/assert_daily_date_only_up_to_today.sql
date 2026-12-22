SELECT *
FROM {{ ref('stg_fact_daily') }}
WHERE date > NOW()::date
