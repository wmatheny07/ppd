{#
  Day D's UV exposure next to the night that follows it. Sleep record_date is the date
  you wake, so the night after day D is record_date D + 1.

  Rolling exposure windows let the dashboard test cumulative effects, and the
  *_vs_baseline columns subtract the person's trailing 28-night average so a seasonal
  drift in sleep does not masquerade as a UV effect.
#}
{{ config(materialized='table') }}

WITH exposure AS (

    SELECT
        *
        , AVG(uv_dose_sed) OVER w3 AS uv_dose_sed_3d_avg
        , AVG(uv_dose_sed) OVER w7 AS uv_dose_sed_7d_avg
        , AVG(daylight_minutes) OVER w7 AS daylight_minutes_7d_avg
        , NTILE(4) OVER (PARTITION BY person ORDER BY uv_dose_sed) AS uv_dose_quartile
    FROM {{ ref('fct_uv_exposure_daily') }}
    WINDOW
        w3 AS (PARTITION BY person ORDER BY exposure_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
        , w7 AS (PARTITION BY person ORDER BY exposure_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)

)

, sleep AS (

    SELECT
        record_date
        , person
        , sleep_start
        , sleep_end
        , in_bed_start
        , total_sleep - COALESCE(awake, 0) AS sleep_hours
        , deep
        , rem
        , core
        , awake
        , (total_sleep - COALESCE(awake, 0)) / NULLIF(total_sleep, 0) AS sleep_efficiency
        , deep / NULLIF(total_sleep - COALESCE(awake, 0), 0) AS deep_pct
        , rem / NULLIF(total_sleep - COALESCE(awake, 0), 0) AS rem_pct
        -- Bedtime as hours after 18:00 so 23:30 (5.5) and 00:30 (6.5) order correctly.
        , EXTRACT(EPOCH FROM sleep_start - (sleep_start::DATE + TIME '18:00')) / 3600.0
            + CASE WHEN sleep_start::TIME < TIME '18:00' THEN 24 ELSE 0 END AS sleep_onset_hours_after_6pm
        , EXTRACT(EPOCH FROM sleep_end - sleep_end::DATE) / 3600.0 AS wake_hour
        , EXTRACT(EPOCH FROM sleep_start - in_bed_start) / 60.0 AS sleep_latency_minutes
    FROM {{ ref('fct_sleep_metrics') }}
    WHERE total_sleep > 0

)

, sleep_with_baseline AS (

    SELECT
        *
        , AVG(sleep_hours) OVER b AS sleep_hours_baseline
        , AVG(deep_pct) OVER b AS deep_pct_baseline
        , AVG(sleep_onset_hours_after_6pm) OVER b AS sleep_onset_baseline
    FROM sleep
    WINDOW b AS (
        PARTITION BY person ORDER BY record_date
        RANGE BETWEEN INTERVAL '28 days' PRECEDING AND INTERVAL '1 day' PRECEDING
    )

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['e.person', 'e.exposure_date']) }} AS id
    , e.exposure_date
    , s.record_date AS sleep_record_date
    , e.person
    , e.location_id
    , e.is_weekend

    -- Exposure (day D)
    , e.daylight_readings
    , e.daylight_minutes
    , e.uv_dose_sed
    , e.uv_index_minutes
    , e.peak_uv_exposed
    , e.minutes_uv_3_plus
    , e.minutes_uv_6_plus
    , e.morning_minutes
    , e.midday_minutes
    , e.evening_minutes
    , e.morning_uv_dose_sed
    , e.first_daylight_at
    , e.last_daylight_at
    , e.ambient_uv_max
    , e.share_of_ambient_dose
    , e.uv_dose_band
    , e.uv_dose_quartile
    , e.uv_dose_sed_3d_avg
    , e.uv_dose_sed_7d_avg
    , e.daylight_minutes_7d_avg

    -- Sleep (night after day D)
    , s.sleep_start
    , s.sleep_end
    , s.sleep_hours
    , s.deep
    , s.rem
    , s.core
    , s.awake
    , s.sleep_efficiency
    , s.deep_pct
    , s.rem_pct
    , s.sleep_onset_hours_after_6pm
    , s.wake_hour
    , s.sleep_latency_minutes

    -- Sleep relative to the person's previous 28 nights
    , s.sleep_hours - s.sleep_hours_baseline AS sleep_hours_vs_baseline
    , s.deep_pct - s.deep_pct_baseline AS deep_pct_vs_baseline
    , s.sleep_onset_hours_after_6pm - s.sleep_onset_baseline AS sleep_onset_vs_baseline
FROM exposure AS e
INNER JOIN sleep_with_baseline AS s
    ON s.person = e.person
    AND s.record_date = e.exposure_date + 1
