SELECT *
FROM {{ref('stg_fact_monthly')}}
UNION ALL
SELECT *
FROM {{ref('stg_fact_daily')}}