SELECT 
    city,
    year,
    month
FROM {{ref('stg_fact_monthly')}}
WHERE sample_count < 0 OR sample_count > 31