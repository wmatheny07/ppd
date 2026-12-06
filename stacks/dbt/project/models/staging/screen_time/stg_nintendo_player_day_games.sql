{#
  Minutes per Switch profile, per game, per day. Recent days come from the daily
  summaries (titles included, refreshed through the day); older days from the
  monthly per-day breakdown. Where both exist the daily summary wins.
#}
WITH daily AS (

    SELECT
        d.device_id
        , d.summary_date AS play_date
        , player -> 'profile' ->> 'playerId' AS player_id
        , player -> 'profile' ->> 'nickname' AS nickname
        , game -> 'meta' ->> 'applicationId' AS application_id
        , (game ->> 'playingTime')::INT AS minutes
        , d.payload ->> 'result' = 'ACHIEVED' AS is_final
        , 1 AS source_priority
        , 'daily' AS source
    FROM {{ source('screen_time', 'nintendo_daily_summaries') }} AS d
        , LATERAL JSONB_ARRAY_ELEMENTS(d.payload -> 'players') AS player
        , LATERAL JSONB_ARRAY_ELEMENTS(player -> 'playedGames') AS game

)

, monthly AS (

    SELECT
        m.device_id
        , (day_stat ->> 'date')::DATE AS play_date
        , player -> 'profile' ->> 'playerId' AS player_id
        , player -> 'profile' ->> 'nickname' AS nickname
        , game.key AS application_id
        , (game.value ->> 'totalTime')::INT AS minutes
        , TRUE AS is_final
        , 2 AS source_priority
        , 'monthly' AS source
    FROM {{ source('screen_time', 'nintendo_monthly_summaries') }} AS m
        , LATERAL JSONB_ARRAY_ELEMENTS(m.payload -> 'summary' -> 'players') AS player
        , LATERAL JSONB_ARRAY_ELEMENTS(player -> 'summary' -> 'dailyStats') AS day_stat
        , LATERAL JSONB_EACH(day_stat -> 'games') AS game

)

, combined AS (

    SELECT * FROM daily
    UNION ALL
    SELECT * FROM monthly

)

, best_source_per_day AS (

    -- One source per device/profile/day, so a day is never half daily, half monthly.
    SELECT
        device_id
        , play_date
        , player_id
        , MIN(source_priority) AS source_priority
    FROM combined
    GROUP BY 1, 2, 3

)

SELECT
    c.device_id
    , c.play_date
    , c.player_id
    , c.nickname
    , UPPER(c.application_id) AS application_id
    , c.minutes
    , c.is_final
    , c.source
FROM combined AS c
INNER JOIN best_source_per_day AS b
    USING (device_id, play_date, player_id, source_priority)
WHERE c.minutes > 0
