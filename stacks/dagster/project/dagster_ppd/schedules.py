"""
Schedules for the PPD Dagster instance.

Schedule mapping from Airflow:
  espn_core_ingest        → espn_ingest_schedule      "0 3 * * 6"    (Saturdays 3am ET)
  health_data_pipeline    → health_pipeline_schedule  every 15 min 6-8:45am, then hourly 9am-10pm ET
  nfl_dfs_ingest          → nfl_dfs_ingest_schedule   "0 */2 * * 6,0" (every 2h weekends)

Kafka-sourced:
  weather_pipeline        → weather_pipeline_schedule "*/30 * * * *" (every 30 min, 24/7)

Screen time:
  nintendo_screen_time    → nintendo_screen_time_schedule "20 */4 * * *" (every 4h, on by default)
  dns_activity            → dns_activity_schedule         "50 * * * *"   (hourly, on by default)

Security:
  security_image_scan     → security_scan_schedule       "0 2 * * *"   (daily 2am ET)
  security_version_check  → security_version_check_schedule "0 3 * * 1" (Mondays 3am ET)
"""
from __future__ import annotations

from dagster import DefaultScheduleStatus, ScheduleDefinition

from .jobs.espn_ingest import espn_ingest_job
from .jobs.health_pipeline import health_pipeline_job
from .jobs.mail_pipeline import mail_dbt_job
from .jobs.nfl_dfs_ingest import nfl_dfs_ingest_job
from .jobs.dns_activity import dns_activity_job
from .jobs.nintendo_screen_time import nintendo_screen_time_job
from .jobs.security_scan import security_image_scan_job, security_version_check_job
from .jobs.weather_pipeline import weather_pipeline_job

espn_ingest_schedule = ScheduleDefinition(
    name="espn_ingest_schedule",
    job=espn_ingest_job,
    cron_schedule="0 3 * * 6",       # Saturdays at 3am
    execution_timezone="America/New_York",
)

health_pipeline_schedule = ScheduleDefinition(
    name="health_pipeline_schedule",
    job=health_pipeline_job,
    # Every 15 min 6-8:45am so last night's sleep is ready for the Home Assistant
    # Morning Report, then hourly 9am-10pm ET
    cron_schedule=["*/15 6-8 * * *", "0 9-22 * * *"],
    execution_timezone="America/New_York",
)

nfl_dfs_ingest_schedule = ScheduleDefinition(
    name="nfl_dfs_ingest_schedule",
    job=nfl_dfs_ingest_job,
    cron_schedule="0 */2 * * 6,0",  # Every 2 hours on weekends
    execution_timezone="America/New_York",
)

weather_pipeline_schedule = ScheduleDefinition(
    name="weather_pipeline_schedule",
    job=weather_pipeline_job,
    cron_schedule="*/30 * * * *",   # Every 30 minutes, 24/7
    execution_timezone="America/New_York",
)

mail_dbt_schedule = ScheduleDefinition(
    name="mail_dbt_schedule",
    job=mail_dbt_job,
    cron_schedule="*/30 * * * *",   # Every 30 minutes — builds after sensor-driven runs
    execution_timezone="America/New_York",
)

security_scan_schedule = ScheduleDefinition(
    name="security_scan_schedule",
    job=security_image_scan_job,
    cron_schedule="0 2 * * *",      # Daily at 2am
    execution_timezone="America/New_York",
)

security_version_check_schedule = ScheduleDefinition(
    name="security_version_check_schedule",
    job=security_version_check_job,
    cron_schedule="0 3 * * 1",      # Mondays at 3am
    execution_timezone="America/New_York",
)

nintendo_screen_time_schedule = ScheduleDefinition(
    name="nintendo_screen_time_schedule",
    job=nintendo_screen_time_job,
    cron_schedule="20 */4 * * *",   # Every 4 hours; today's summary keeps updating until midnight
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

dns_activity_schedule = ScheduleDefinition(
    name="dns_activity_schedule",
    job=dns_activity_job,
    cron_schedule="50 * * * *",     # Hourly; AdGuard flushes its log every 1000 lookups
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)
