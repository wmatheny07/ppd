from dagster import Definitions
from dagster_dbt import DbtCliResource

from .alerts import job_failure_alert_sensor
from .assets.health_dbt import health_dbt_assets
from .assets.weather_dbt import weather_dbt_assets
from .assets.mail import raw_mail_documents, enriched_mail_documents, bank_statement_transactions, mail_dbt_assets, mail_scan_sensor
from .jobs.espn_ingest import espn_ingest_job
from .jobs.health_pipeline import health_pipeline_job
from .jobs.health_raw_load import HEALTH_BUCKET
from .jobs.mail_pipeline import mail_dbt_job, mail_pipeline_job
from .jobs.nfl_dfs_ingest import nfl_dfs_ingest_job
from .jobs.dns_activity import dns_activity_job
from .jobs.nintendo_screen_time import nintendo_screen_time_job
from .jobs.security_scan import security_image_scan_job, security_version_check_job
from .jobs.weather_pipeline import weather_pipeline_job
from .resources import AnthropicResource, MinIOResource, PostgresResource
from .schedules import (
    dns_activity_schedule,
    espn_ingest_schedule,
    health_pipeline_schedule,
    mail_dbt_schedule,
    nfl_dfs_ingest_schedule,
    nintendo_screen_time_schedule,
    security_scan_schedule,
    security_version_check_schedule,
    weather_pipeline_schedule,
)

DBT_PROFILES_DIR = "/opt/dbt/profiles"

# Shared DbtCliResource — health, weather, and mail models all live in the same
# analytics project, so they share one resource and one manifest.
_health_dbt = DbtCliResource(
    project_dir="/opt/dagster/dbt/health",
    profiles_dir=DBT_PROFILES_DIR,
    target_path="/opt/dagster/dbt_artifacts/health/target",
)

defs = Definitions(
    assets=[
        health_dbt_assets,
        weather_dbt_assets,
        raw_mail_documents,
        enriched_mail_documents,
        bank_statement_transactions,
        mail_dbt_assets,
    ],
    jobs=[
        espn_ingest_job,
        health_pipeline_job,
        mail_pipeline_job,
        mail_dbt_job,
        nfl_dfs_ingest_job,
        nintendo_screen_time_job,
        dns_activity_job,
        security_image_scan_job,
        security_version_check_job,
        weather_pipeline_job,
    ],
    schedules=[
        espn_ingest_schedule,
        health_pipeline_schedule,
        mail_dbt_schedule,
        nfl_dfs_ingest_schedule,
        nintendo_screen_time_schedule,
        dns_activity_schedule,
        security_scan_schedule,
        security_version_check_schedule,
        weather_pipeline_schedule,
    ],
    sensors=[
        mail_scan_sensor,
        job_failure_alert_sensor,
    ],
    resources={
        "health_dbt": _health_dbt,
        "minio": MinIOResource(),
        "health_minio": MinIOResource(bucket=HEALTH_BUCKET),
        "postgres": PostgresResource(),
        "anthropic": AnthropicResource(),
    },
)
