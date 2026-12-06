{#
  Monitored-device DNS lookups with the device, local time, site and category attached.
  A lookup matches the longest listed domain suffix in seed dns_domain_categories.
#}
WITH names AS (

    SELECT DISTINCT query_name FROM {{ source('dns_activity', 'dns_queries') }}

)

, categorized AS (

    SELECT DISTINCT ON (n.query_name)
        n.query_name
        , c.service
        , c.category
        , c.is_activity
    FROM names AS n
    INNER JOIN {{ ref('dns_domain_categories') }} AS c
        ON n.query_name = c.domain
        OR RIGHT(n.query_name, LENGTH(c.domain) + 1) = '.' || c.domain
    ORDER BY n.query_name, LENGTH(c.domain) DESC

)

, sites AS (

    -- Registered domain: last two labels, or three for names like example.co.uk.
    SELECT
        query_name
        , COALESCE(
            SUBSTRING(query_name FROM '([^.]+\.(?:co|com|org|net|gov|ac)\.[a-z]{2})$')
            , SUBSTRING(query_name FROM '([^.]+\.[^.]+)$')
            , query_name
        ) AS site
    FROM names

)

SELECT
    q.queried_at
    , q.queried_at AT TIME ZONE 'America/New_York' AS queried_at_local
    , d.device
    , d.person
    , d.platform
    , q.client_ip
    , q.query_name
    , s.site
    , COALESCE(c.service, s.site) AS service
    , COALESCE(c.category, 'Uncategorized') AS category
    , COALESCE(c.is_activity, FALSE) AND NOT q.is_blocked AS is_activity
    , q.query_type
    , q.is_blocked
FROM {{ source('dns_activity', 'dns_queries') }} AS q
INNER JOIN {{ ref('dns_client_devices') }} AS d
    ON d.ip = q.client_ip
    AND (q.queried_at AT TIME ZONE 'America/New_York')::DATE
        BETWEEN d.valid_from AND COALESCE(d.valid_to, '9999-12-31'::DATE)
INNER JOIN sites AS s ON s.query_name = q.query_name
LEFT JOIN categorized AS c ON c.query_name = q.query_name
