"""
Load Nintendo Switch play time from the Nintendo Switch Parental Controls API.

Uses pynintendoparental (unofficial; the API behind Nintendo's parental-controls
phone app) and stores the responses as raw JSON so the dbt models can be shaped
around them. Read-only: this job never calls the settings or play-timer endpoints.

Tables (schema screen_time):
  nintendo_devices            one row per console, refreshed each run
  nintendo_daily_summaries    one row per console per day; today's row is upserted
                              until the day ends. Rows Nintendo stops returning are kept.
  nintendo_monthly_summaries  one row per console per month, for every month the API
                              still lists as available (backfills history on first run)

Requires env NINTENDO_SESSION_TOKEN (1Password: Peak Precision Data / Nintendo Parental).

Required resources:
  postgres  PostgresResource
"""
from __future__ import annotations

import asyncio
import json
import os

from dagster import In, Nothing, Out, job, op, get_dagster_logger

from ..resources import PostgresResource
from .health_pipeline import DBT_ARTIFACTS_DIR, DBT_PROFILES_DIR, DBT_PROJECT_DIR, _run_dbt

SCHEMA = "screen_time"
TIMEZONE = "America/New_York"
LANGUAGE = "en-US"

DDL = f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA};

CREATE TABLE IF NOT EXISTS {SCHEMA}.nintendo_devices (
    device_id   TEXT PRIMARY KEY,
    label       TEXT,
    payload     JSONB NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {SCHEMA}.nintendo_daily_summaries (
    device_id         TEXT NOT NULL,
    summary_date      DATE NOT NULL,
    payload           JSONB NOT NULL,
    first_fetched_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    fetched_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, summary_date)
);

CREATE TABLE IF NOT EXISTS {SCHEMA}.nintendo_monthly_summaries (
    device_id   TEXT NOT NULL,
    year        INT NOT NULL,
    month       INT NOT NULL,
    payload     JSONB NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, year, month)
);
"""

UPSERT_DEVICE = f"""
    INSERT INTO {SCHEMA}.nintendo_devices (device_id, label, payload, fetched_at)
    VALUES (%s, %s, %s::jsonb, NOW())
    ON CONFLICT (device_id) DO UPDATE SET
        label = EXCLUDED.label, payload = EXCLUDED.payload, fetched_at = NOW()
"""

UPSERT_DAILY = f"""
    INSERT INTO {SCHEMA}.nintendo_daily_summaries (device_id, summary_date, payload)
    VALUES (%s, %s, %s::jsonb)
    ON CONFLICT (device_id, summary_date) DO UPDATE SET
        payload = EXCLUDED.payload, fetched_at = NOW()
    WHERE {SCHEMA}.nintendo_daily_summaries.payload IS DISTINCT FROM EXCLUDED.payload
"""

UPSERT_MONTHLY = f"""
    INSERT INTO {SCHEMA}.nintendo_monthly_summaries (device_id, year, month, payload)
    VALUES (%s, %s, %s, %s::jsonb)
    ON CONFLICT (device_id, year, month) DO UPDATE SET
        payload = EXCLUDED.payload, fetched_at = NOW()
"""


# Never stored: the console's parental-controls PIN and push/pairing credentials.
SENSITIVE_DEVICE_KEYS = ("synchronizedUnlockCode", "notificationToken", "links")


def _scrub_device(dev: dict) -> dict:
    dev = json.loads(json.dumps(dev))
    for key in SENSITIVE_DEVICE_KEYS:
        dev.get("device", {}).pop(key, None)
    return dev


async def _fetch_all(session_token: str) -> dict:
    """Return devices, daily summaries and monthly summaries as raw JSON."""
    # Imported here so a missing package fails only this job, not the code location.
    import aiohttp
    from pynintendoauth.exceptions import HttpException
    from pynintendoparental.api import Api
    from pynintendoparental.authenticator import Authenticator

    async with aiohttp.ClientSession() as session:
        auth = Authenticator(session_token=session_token, client_session=session)
        await auth.async_complete_login(use_session_token=True)
        api = Api(auth, TIMEZONE, LANGUAGE)

        devices = (await api.async_get_account_devices())["json"].get("ownedDevices", [])
        out = {"devices": devices, "daily": [], "monthly": []}
        for dev in devices:
            device_id = dev["deviceId"]
            daily = await api.async_get_device_daily_summaries(device_id)
            out["daily"] += [(device_id, d) for d in daily["json"].get("dailySummaries", [])]

            try:
                listing = await api.async_get_device_monthly_summaries(device_id)
                available = listing["json"].get("available", [])
            except HttpException:
                available = []
            for ym in available:
                try:
                    resp = await api.async_get_device_monthly_summary(
                        device_id, int(ym["year"]), int(ym["month"]))
                    out["monthly"].append((device_id, int(ym["year"]), int(ym["month"]), resp["json"]))
                except HttpException as exc:
                    get_dagster_logger().warning(
                        "Monthly summary %s-%s for %s failed: %s", ym["year"], ym["month"], device_id, exc)
        return out


@op(required_resource_keys={"postgres"}, out=Out(Nothing))
def load_nintendo_play_summaries(context) -> None:
    log = get_dagster_logger()
    pg: PostgresResource = context.resources.postgres

    token = os.environ.get("NINTENDO_SESSION_TOKEN", "").strip()
    if not token:
        raise Exception("NINTENDO_SESSION_TOKEN is not set; run /opt/util/nintendo-session-token.sh")

    data = asyncio.run(_fetch_all(token))
    pg.execute(DDL)

    pg.execute_many(UPSERT_DEVICE, [
        (d["deviceId"], d.get("label"), json.dumps(_scrub_device(d))) for d in data["devices"]
    ])
    pg.execute_many(UPSERT_DAILY, [
        (device_id, d["date"], json.dumps(d)) for device_id, d in data["daily"] if d.get("date")
    ])
    pg.execute_many(UPSERT_MONTHLY, [
        (device_id, y, m, json.dumps(p)) for device_id, y, m, p in data["monthly"]
    ])

    log.info(
        "Nintendo: %d console(s), %d daily summaries, %d monthly summaries",
        len(data["devices"]), len(data["daily"]), len(data["monthly"]),
    )


@op(ins={"start": In(Nothing)})
def dbt_build_screen_time(context) -> None:
    """Rebuild the screen-time staging and mart models (tag:screen_time)."""
    _run_dbt(get_dagster_logger(), f"""
        set -euo pipefail
        cd {DBT_PROJECT_DIR}
        mkdir -p {DBT_ARTIFACTS_DIR}/screen_time/logs {DBT_ARTIFACTS_DIR}/screen_time/target
        dbt build \\
            --profiles-dir {DBT_PROFILES_DIR} \\
            --target-path {DBT_ARTIFACTS_DIR}/screen_time/target \\
            --log-path {DBT_ARTIFACTS_DIR}/screen_time/logs \\
            --select "tag:screen_time"
    """)


@job(tags={"domain": "screen_time"})
def nintendo_screen_time_job():
    dbt_build_screen_time(start=load_nintendo_play_summaries())
