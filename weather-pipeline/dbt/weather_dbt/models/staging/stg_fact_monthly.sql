SELECT
    load_id
FROM {{ source('stg_gold', 'stg_weather_monthly') }}