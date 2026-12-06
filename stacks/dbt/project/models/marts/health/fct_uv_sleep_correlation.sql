{#
  Pearson correlation between each UV exposure feature and each sleep outcome, per
  person, over all nights and over the last 60 nights. Small n makes r noisy: treat
  |r| < 0.2 or n < 30 as no evidence of an effect.
#}
{{ config(materialized='table') }}

{% set exposures = {
    'uv_dose_sed': '1. UV dose',
    'daylight_minutes': '2. Daylight',
    'morning_minutes': '3. AM light',
    'minutes_uv_6_plus': '4. UV 6+ min',
    'uv_dose_sed_7d_avg': '5. 7-day UV',
} %}
{% set outcomes = {
    'sleep_hours': '1. Sleep hours',
    'sleep_hours_vs_baseline': '2. Sleep vs. usual',
    'sleep_efficiency': '3. Efficiency',
    'deep_pct': '4. Deep %',
    'rem_pct': '5. REM %',
    'sleep_onset_hours_after_6pm': '6. Bedtime (later = +)',
} %}
{% set windows = {'all_nights': none, 'last_60_nights': 60} %}

{% for window_name, days in windows.items() %}
{% for x, x_label in exposures.items() %}
{% for y, y_label in outcomes.items() %}
SELECT
    person
    , '{{ window_name }}' AS time_window
    , '{{ x }}' AS exposure_feature
    , '{{ y }}' AS sleep_metric
    , '{{ x_label }}' AS exposure_label
    , '{{ y_label }}' AS sleep_metric_label
    , COUNT(*) FILTER (WHERE {{ x }} IS NOT NULL AND {{ y }} IS NOT NULL) AS n_nights
    , CORR({{ x }}, {{ y }}) AS pearson_r
    , REGR_SLOPE({{ y }}, {{ x }}) AS slope
FROM {{ ref('fct_uv_sleep_response') }}
WHERE daylight_readings > 0
{%- if days %}
    AND exposure_date >= CURRENT_DATE - {{ days }}
{%- endif %}
GROUP BY person
{% if not loop.last %}UNION ALL{% endif %}
{% endfor %}
{% if not loop.last %}UNION ALL{% endif %}
{% endfor %}
{% if not loop.last %}UNION ALL{% endif %}
{% endfor %}
