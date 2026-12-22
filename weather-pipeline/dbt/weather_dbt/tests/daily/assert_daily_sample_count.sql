SELECT *
FROM {{ ref('stg_fact_daily') }}
WHERE sample_count < 1
   OR sample_count > 24