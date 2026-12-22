SELECT 
    date
FROM {{ ref('stg_fact_daily') }}
WHERE date::TEXT !~ '^\d{4}-\d{2}-\d{2}$'