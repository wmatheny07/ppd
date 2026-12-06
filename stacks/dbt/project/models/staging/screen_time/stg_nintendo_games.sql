-- Game titles by application ID, from daily playedGames and monthly rankings.
WITH titles AS (

    SELECT
        game -> 'meta' ->> 'applicationId' AS application_id
        , game -> 'meta' ->> 'title' AS title
        , (game -> 'meta' ->> 'hasUgc')::BOOLEAN AS has_user_generated_content
        , d.fetched_at
    FROM {{ source('screen_time', 'nintendo_daily_summaries') }} AS d
        , LATERAL JSONB_ARRAY_ELEMENTS(d.payload -> 'players') AS player
        , LATERAL JSONB_ARRAY_ELEMENTS(player -> 'playedGames') AS game

    UNION ALL

    SELECT
        r -> 'stat' -> 'meta' ->> 'applicationId'
        , r -> 'stat' -> 'meta' ->> 'title'
        , (r -> 'stat' -> 'meta' ->> 'hasUgc')::BOOLEAN
        , m.fetched_at
    FROM {{ source('screen_time', 'nintendo_monthly_summaries') }} AS m
        , LATERAL JSONB_ARRAY_ELEMENTS(m.payload -> 'summary' -> 'players') AS player
        , LATERAL JSONB_ARRAY_ELEMENTS(player -> 'summary' -> 'ranking') AS r

)

SELECT DISTINCT ON (UPPER(application_id))
    UPPER(application_id) AS application_id
    , title
    , has_user_generated_content
FROM titles
WHERE application_id IS NOT NULL
ORDER BY UPPER(application_id), fetched_at DESC
