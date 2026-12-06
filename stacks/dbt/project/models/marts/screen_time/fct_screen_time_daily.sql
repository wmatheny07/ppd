{#
  One row per person, platform and calendar day, including zero-minute days, from
  the person's first recorded day on that platform through today.

  Each day is compared with the person's trailing 28-day average on that platform
  (excluding the day itself). is_above_average flags days more than one standard
  deviation above it: the "above average screen time" days to compare with behavior.
  Today's row is partial until is_final is true.
#}
{{ config(materialized='table') }}

WITH app_days AS (

    SELECT * FROM {{ ref('fct_screen_time_app_daily') }}

)

, local_today AS (

    -- The database runs in UTC; the console and the household are on Eastern time.
    SELECT (NOW() AT TIME ZONE 'America/New_York')::DATE AS today

)

, totals AS (

    -- Nintendo's own per-profile daily total, so figures match the Parental Controls app.
    SELECT
        COALESCE(p.person, 'unmapped') AS person
        , 'nintendo_switch' AS platform
        , d.play_date
        , SUM(d.minutes) AS minutes
        , BOOL_AND(d.is_final) AS is_final
    FROM {{ ref('stg_nintendo_player_days') }} AS d
    LEFT JOIN {{ ref('screen_time_profiles') }} AS p
        ON p.platform = 'nintendo' AND p.account_id = d.player_id
    GROUP BY 1, 2, 3

)

, apps AS (

    SELECT person, platform, play_date, COUNT(DISTINCT app_id) AS apps_used
    FROM app_days
    GROUP BY 1, 2, 3

)

, top_app AS (

    SELECT DISTINCT ON (person, platform, play_date)
        person
        , platform
        , play_date
        , app_name AS top_app
        , minutes AS top_app_minutes
    FROM app_days
    ORDER BY person, platform, play_date, minutes DESC, app_name

)

, spine AS (

    SELECT
        person
        , platform
        , GENERATE_SERIES(MIN(play_date), (SELECT today FROM local_today), INTERVAL '1 day')::DATE AS play_date
    FROM totals
    WHERE minutes > 0
    GROUP BY 1, 2

)

, daily AS (

    SELECT
        s.person
        , s.platform
        , s.play_date
        , COALESCE(t.minutes, 0) AS minutes
        , COALESCE(a.apps_used, 0) AS apps_used
        , ta.top_app
        , ta.top_app_minutes
        , COALESCE(t.is_final, s.play_date < (SELECT today FROM local_today)) AS is_final
    FROM spine AS s
    LEFT JOIN totals AS t USING (person, platform, play_date)
    LEFT JOIN apps AS a USING (person, platform, play_date)
    LEFT JOIN top_app AS ta USING (person, platform, play_date)

)

, with_baseline AS (

    SELECT
        *
        , AVG(minutes) OVER prior_28 AS baseline_28d_avg
        , STDDEV_SAMP(minutes) OVER prior_28 AS baseline_28d_stddev
        , COUNT(*) OVER prior_28 AS baseline_days
        , AVG(minutes) OVER last7 AS rolling_7d_avg
    FROM daily
    WINDOW
        prior_28 AS (
            PARTITION BY person, platform ORDER BY play_date
            ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING
        )
        , last7 AS (
            PARTITION BY person, platform ORDER BY play_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['person', 'platform', 'play_date']) }} AS id
    , play_date
    , person
    , platform
    , EXTRACT(ISODOW FROM play_date) IN (6, 7) AS is_weekend
    , minutes
    , ROUND(minutes / 60.0, 2) AS hours
    , apps_used
    , top_app
    , top_app_minutes
    , rolling_7d_avg
    , baseline_28d_avg
    , minutes - baseline_28d_avg AS minutes_vs_baseline
    , (minutes - baseline_28d_avg) / NULLIF(baseline_28d_stddev, 0) AS baseline_z_score
    , COALESCE(
        baseline_days >= 14
        AND minutes > baseline_28d_avg + COALESCE(baseline_28d_stddev, 0),
        FALSE
    ) AS is_above_average
    , is_final
FROM with_baseline
