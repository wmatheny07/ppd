{#
  One row per person per day of UV coverage: how much daylight the watch saw, the UV
  dose during it, and when in the day it happened. Days with no daylight readings
  still appear (zero exposure) so low-exposure days are not silently dropped; check
  daylight_readings = 0 to spot days the watch may not have been worn.
#}
{{ config(
    materialized='incremental',
    unique_key=['exposure_date', 'person'],
    incremental_strategy='delete+insert'
) }}

WITH person_days AS (

    -- Every day with hourly UV at the person's location.
    SELECT DISTINCT
        loc.person
        , loc.location_id
        , w.observation_time::DATE AS exposure_date
    FROM {{ ref('person_location_history') }} AS loc
    INNER JOIN {{ ref('stg_weather_observations') }} AS w
        ON w.location_id = loc.location_id
        AND w.data_resolution = 'hourly'
        AND w.observation_time::DATE >= loc.valid_from
        AND w.observation_time::DATE <= COALESCE(loc.valid_to, DATE '9999-12-31')
    WHERE w.observation_time::DATE < CURRENT_DATE  -- today is still forecast and incomplete
    {%- if is_incremental() %}
        AND w.observation_time::DATE >= {{ earliest_person_watermark('exposure_date') }} - INTERVAL '30 days'
    {%- endif %}

)

, ambient AS (

    SELECT
        location_id
        , observation_time::DATE AS ambient_date
        , MAX(uv_index) AS ambient_uv_max
        , SUM(uv_index) * 60 * 1.5 / 100.0 AS ambient_dose_sed  -- full-day outdoor dose
    FROM {{ ref('stg_weather_observations') }}
    WHERE data_resolution = 'hourly'
    GROUP BY 1, 2

)

, exposure AS (

    SELECT
        person
        , reading_date
        , COUNT(*) AS daylight_readings
        , SUM(daylight_minutes) AS daylight_minutes
        , SUM(uv_index_minutes) AS uv_index_minutes
        , SUM(uv_dose_sed) AS uv_dose_sed
        , MAX(uv_index) FILTER (WHERE daylight_minutes > 0) AS peak_uv_exposed
        , SUM(daylight_minutes) FILTER (WHERE uv_index >= 3) AS minutes_uv_3_plus
        , SUM(daylight_minutes) FILTER (WHERE uv_index >= 6) AS minutes_uv_6_plus
        , SUM(daylight_minutes) FILTER (WHERE uv_index >= 8) AS minutes_uv_8_plus
        -- Time-of-day split: morning light matters most for circadian timing.
        , SUM(daylight_minutes) FILTER (WHERE reading_ts::TIME < TIME '10:00') AS morning_minutes
        , SUM(daylight_minutes) FILTER (WHERE reading_ts::TIME >= TIME '10:00' AND reading_ts::TIME < TIME '16:00') AS midday_minutes
        , SUM(daylight_minutes) FILTER (WHERE reading_ts::TIME >= TIME '16:00') AS evening_minutes
        , SUM(uv_dose_sed) FILTER (WHERE reading_ts::TIME < TIME '10:00') AS morning_uv_dose_sed
        , MIN(reading_ts) AS first_daylight_at
        , MAX(reading_ts) AS last_daylight_at
    FROM {{ ref('int_health_uv_exposure_minutes') }}
    GROUP BY 1, 2

)

SELECT
    pd.exposure_date
    , pd.person
    , pd.location_id
    , EXTRACT(ISODOW FROM pd.exposure_date) IN (6, 7) AS is_weekend
    , a.ambient_uv_max
    , a.ambient_dose_sed
    , COALESCE(e.daylight_readings, 0) AS daylight_readings
    , COALESCE(e.daylight_minutes, 0) AS daylight_minutes
    , COALESCE(e.uv_index_minutes, 0) AS uv_index_minutes
    , COALESCE(e.uv_dose_sed, 0) AS uv_dose_sed
    , e.peak_uv_exposed
    , COALESCE(e.minutes_uv_3_plus, 0) AS minutes_uv_3_plus
    , COALESCE(e.minutes_uv_6_plus, 0) AS minutes_uv_6_plus
    , COALESCE(e.minutes_uv_8_plus, 0) AS minutes_uv_8_plus
    , COALESCE(e.morning_minutes, 0) AS morning_minutes
    , COALESCE(e.midday_minutes, 0) AS midday_minutes
    , COALESCE(e.evening_minutes, 0) AS evening_minutes
    , COALESCE(e.morning_uv_dose_sed, 0) AS morning_uv_dose_sed
    , e.first_daylight_at
    , e.last_daylight_at
    -- Share of the day's available outdoor UV that the person actually received.
    , COALESCE(e.uv_dose_sed, 0) / NULLIF(a.ambient_dose_sed, 0) AS share_of_ambient_dose
    , CASE
        WHEN COALESCE(e.uv_dose_sed, 0) = 0 THEN 'none'
        WHEN e.uv_dose_sed < 1 THEN 'low'
        WHEN e.uv_dose_sed < 3 THEN 'moderate'
        WHEN e.uv_dose_sed < 6 THEN 'high'
        ELSE 'very_high'
    END AS uv_dose_band
FROM person_days AS pd
INNER JOIN ambient AS a
    ON a.location_id = pd.location_id
    AND a.ambient_date = pd.exposure_date
LEFT JOIN exposure AS e
    ON e.person = pd.person
    AND e.reading_date = pd.exposure_date
