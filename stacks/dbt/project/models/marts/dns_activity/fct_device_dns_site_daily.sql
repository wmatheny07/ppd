-- Lookups per monitored device, site and local day. One site can span services.
{{ config(materialized='table') }}

SELECT
    {{ dbt_utils.generate_surrogate_key(['device', 'queried_at_local::DATE', 'site', 'service', 'category']) }} AS id
    , queried_at_local::DATE AS activity_date
    , device
    , person
    , platform
    , site
    , service
    , category
    , COUNT(*) AS queries
    , COUNT(*) FILTER (WHERE is_blocked) AS blocked_queries
    , 15 * COUNT(DISTINCT DATE_BIN('15 minutes', queried_at_local, '2000-01-01'))
        FILTER (WHERE is_activity) AS est_active_minutes
    , MIN(queried_at_local) AS first_seen_at
    , MAX(queried_at_local) AS last_seen_at
FROM {{ ref('stg_dns_queries') }}
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
