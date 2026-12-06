-- Estimated active minutes per monitored device, service and local day. Slots are counted
-- once per service, however many of its domains were contacted.
{{ config(materialized='table') }}

SELECT
    {{ dbt_utils.generate_surrogate_key(['device', 'queried_at_local::DATE', 'service', 'category']) }} AS id
    , queried_at_local::DATE AS activity_date
    , device
    , person
    , platform
    , service
    , category
    , COUNT(*) AS queries
    , COUNT(*) FILTER (WHERE is_blocked) AS blocked_queries
    , 15 * COUNT(DISTINCT DATE_BIN('15 minutes', queried_at_local, '2000-01-01'))
        FILTER (WHERE is_activity) AS est_active_minutes
    , MIN(queried_at_local) FILTER (WHERE is_activity) AS first_active_at
    , MAX(queried_at_local) FILTER (WHERE is_activity) AS last_active_at
FROM {{ ref('stg_dns_queries') }}
GROUP BY 1, 2, 3, 4, 5, 6, 7
