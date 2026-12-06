{#
  Each minute Apple Watch detected daylight, paired with the ambient UV index where
  the person lived that day (seed person_location_history).

  Open-Meteo's hourly uv_index is the average over the PRECEDING hour: its clear-sky
  curve is symmetric about the 14:00 label while solar noon is ~13:25 EDT. So a minute
  at 13:xx takes the 14:00 row. Both sides are local Eastern wall time.

  UV coverage starts 2026-04-06; earlier daylight minutes have no UV and are dropped.

  Dose: 1 UV index unit = 25 mW/m² erythemal irradiance, so one minute at UVI 1 is
  1.5 J/m², and 1 SED (standard erythemal dose) = 100 J/m². This is the AMBIENT dose
  on a horizontal surface while outdoors in daylight; actual skin dose is lower
  (shade, posture, clothing, sunscreen). Use it as a relative exposure measure.
#}
{{ config(
    materialized='incremental',
    unique_key=['person', 'reading_ts'],
    incremental_strategy='delete+insert'
) }}

WITH daylight AS (

    SELECT
        record_date AS reading_ts
        , person
        , time_in_daylight AS daylight_minutes
    FROM {{ ref('vw_time_in_daylight') }}
    WHERE time_in_daylight > 0
        AND record_date >= DATE '2026-04-06'
    {%- if is_incremental() %}
        -- Re-check 30 days so late exports and corrected weather hours are picked up.
        AND record_date >= {{ earliest_person_watermark('reading_ts') }} - INTERVAL '30 days'
    {%- endif %}

)

, uv_hourly AS (

    SELECT
        location_id
        , observation_time AS uv_hour_end
        , uv_index
        , uv_index_clear_sky
        , cloud_cover_pct
    FROM {{ ref('stg_weather_observations') }}
    WHERE data_resolution = 'hourly'
        AND uv_index IS NOT NULL

)

SELECT
    d.reading_ts
    , d.reading_ts::DATE AS reading_date
    , d.person
    , loc.location_id
    , d.daylight_minutes
    , u.uv_index
    , u.uv_index_clear_sky
    , u.cloud_cover_pct
    , d.daylight_minutes * u.uv_index AS uv_index_minutes
    , d.daylight_minutes * u.uv_index * 1.5 / 100.0 AS uv_dose_sed
    , CASE
        WHEN u.uv_index >= 11 THEN 'extreme'
        WHEN u.uv_index >= 8 THEN 'very_high'
        WHEN u.uv_index >= 6 THEN 'high'
        WHEN u.uv_index >= 3 THEN 'moderate'
        ELSE 'low'
    END AS uv_risk_category
FROM daylight AS d
INNER JOIN {{ ref('person_location_history') }} AS loc
    ON loc.person = d.person
    AND d.reading_ts::DATE >= loc.valid_from
    AND d.reading_ts::DATE <= COALESCE(loc.valid_to, DATE '9999-12-31')
INNER JOIN uv_hourly AS u
    ON u.location_id = loc.location_id
    AND u.uv_hour_end = DATE_TRUNC('hour', d.reading_ts) + INTERVAL '1 hour'
