{#
  Minutes per Switch profile per day as Nintendo reports them (the figure in the
  Parental Controls app). Per-game minutes are rounded separately, so their sum can
  differ from this by a few minutes. Daily summaries win over the monthly breakdown.
#}
WITH daily AS (

    SELECT
        d.device_id
        , d.summary_date AS play_date
        , player -> 'profile' ->> 'playerId' AS player_id
        , (player ->> 'playingTime')::INT AS minutes
        , d.payload ->> 'result' = 'ACHIEVED' AS is_final
        , 1 AS source_priority
    FROM {{ source('screen_time', 'nintendo_daily_summaries') }} AS d
        , LATERAL JSONB_ARRAY_ELEMENTS(d.payload -> 'players') AS player

)

, monthly AS (

    SELECT
        m.device_id
        , (day_stat ->> 'date')::DATE AS play_date
        , player -> 'profile' ->> 'playerId' AS player_id
        , (day_stat ->> 'totalTime')::INT AS minutes
        , TRUE AS is_final
        , 2 AS source_priority
    FROM {{ source('screen_time', 'nintendo_monthly_summaries') }} AS m
        , LATERAL JSONB_ARRAY_ELEMENTS(m.payload -> 'summary' -> 'players') AS player
        , LATERAL JSONB_ARRAY_ELEMENTS(player -> 'summary' -> 'dailyStats') AS day_stat

)

SELECT DISTINCT ON (device_id, play_date, player_id)
    device_id
    , play_date
    , player_id
    , minutes
    , is_final
    , CASE source_priority WHEN 1 THEN 'daily' ELSE 'monthly' END AS source
FROM (
    SELECT * FROM daily
    UNION ALL
    SELECT * FROM monthly
) AS combined
ORDER BY device_id, play_date, player_id, source_priority
