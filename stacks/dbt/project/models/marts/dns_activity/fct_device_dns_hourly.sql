-- Lookups and estimated active minutes per monitored device per local hour.
{{ config(materialized='table') }}

SELECT
    {{ dbt_utils.generate_surrogate_key(['device', "DATE_TRUNC('hour', queried_at_local)"]) }} AS id
    , DATE_TRUNC('hour', queried_at_local) AS activity_hour
    , queried_at_local::DATE AS activity_date
    , EXTRACT(HOUR FROM queried_at_local)::INT AS hour_of_day
    , device
    , person
    , platform
    , COUNT(*) AS queries
    , COUNT(*) FILTER (WHERE is_blocked) AS blocked_queries
    , 15 * COUNT(DISTINCT FLOOR(EXTRACT(MINUTE FROM queried_at_local) / 15))
        FILTER (WHERE is_activity) AS est_active_minutes
FROM {{ ref('stg_dns_queries') }}
GROUP BY 1, 2, 3, 4, 5, 6, 7
