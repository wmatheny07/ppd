-- Minutes per person, per app or game, per day, across screen-time sources.
-- Platforms so far: nintendo_switch. The iPad will be added as a second platform.
{{ config(materialized='table') }}

WITH base AS (

SELECT
    {{ dbt_utils.generate_surrogate_key(['g.device_id', 'g.player_id', 'g.play_date', 'g.application_id']) }} AS id
    , g.play_date
    , COALESCE(p.person, 'unmapped') AS person
    , p.role
    , 'nintendo_switch' AS platform
    , g.device_id
    , dev.label AS device_label
    , g.player_id AS account_id
    , g.nickname AS account_name
    , g.application_id AS app_id
    , COALESCE(t.title, g.application_id) AS app_name
    , t.has_user_generated_content
    , g.minutes
    , g.is_final
    , g.source
FROM {{ ref('stg_nintendo_player_day_games') }} AS g
LEFT JOIN {{ ref('screen_time_profiles') }} AS p
    ON p.platform = 'nintendo' AND p.account_id = g.player_id
LEFT JOIN {{ ref('stg_nintendo_games') }} AS t
    ON t.application_id = g.application_id
LEFT JOIN {{ source('screen_time', 'nintendo_devices') }} AS dev
    ON dev.device_id = g.device_id

)

, recent_rank AS (

    -- Each person's top games by minutes over the last 60 days, for chart grouping.
    SELECT
        person
        , app_id
        , RANK() OVER (PARTITION BY person ORDER BY SUM(minutes) DESC) AS rank_60d
    FROM base
    WHERE play_date > (NOW() AT TIME ZONE 'America/New_York')::DATE - 60
    GROUP BY person, app_id

)

SELECT
    base.*
    , r.rank_60d
    , CASE WHEN r.rank_60d <= 4 THEN base.app_name ELSE 'Other games' END AS game_group
FROM base
LEFT JOIN recent_rank AS r
    USING (person, app_id)
