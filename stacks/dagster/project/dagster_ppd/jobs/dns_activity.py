"""
Load AdGuard Home DNS lookups for the household's monitored devices.

Only devices listed in the dbt seed dns_client_devices are stored, and only for dates
inside valid_from..valid_to. Everyone else's lookups are skipped and never reach
Postgres. DNS answers are not stored.

AdGuard appends JSON lines to querylog.json and renames it to querylog.json.1 when it
rotates. The job remembers a byte offset per file (by inode), so each run reads only new
lines. Inserts are idempotent, so a re-read is harmless. After adding a device or
changing its dates, run once with config full_rescan: true to backfill from the log.

Tables (schema screen_time):
  dns_queries        one row per lookup by a monitored device
  dns_ingest_state   read position per log file

Requires the AdGuard data directory mounted read-only at ADGUARD_LOG_DIR (/adguard).
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from dagster import Field, In, Nothing, Out, get_dagster_logger, job, op

from ..resources import PostgresResource
from .health_pipeline import DBT_ARTIFACTS_DIR, DBT_PROFILES_DIR, DBT_PROJECT_DIR, _run_dbt

SCHEMA = "screen_time"
LOCAL_TZ = ZoneInfo("America/New_York")
LOG_FILES = ("querylog.json.1", "querylog.json")   # oldest first
BATCH = 5000

DDL = f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA};

CREATE TABLE IF NOT EXISTS {SCHEMA}.dns_queries (
    queried_at   TIMESTAMPTZ NOT NULL,
    client_ip    TEXT NOT NULL,
    query_name   TEXT NOT NULL,
    query_type   TEXT NOT NULL,
    is_blocked   BOOLEAN NOT NULL,
    is_cached    BOOLEAN NOT NULL,
    fetched_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (queried_at, client_ip, query_name, query_type)
);

CREATE TABLE IF NOT EXISTS {SCHEMA}.dns_ingest_state (
    inode        BIGINT PRIMARY KEY,
    byte_offset  BIGINT NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

INSERT = f"""
    INSERT INTO {SCHEMA}.dns_queries
        (queried_at, client_ip, query_name, query_type, is_blocked, is_cached)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT DO NOTHING
"""

SAVE_STATE = f"""
    INSERT INTO {SCHEMA}.dns_ingest_state (inode, byte_offset) VALUES (%s, %s)
    ON CONFLICT (inode) DO UPDATE SET byte_offset = EXCLUDED.byte_offset, updated_at = NOW()
"""


def parse_line(line: bytes, devices: dict) -> tuple | None:
    """One log line -> row tuple, or None if it is not a monitored device."""
    try:
        rec = json.loads(line)
        windows = devices.get(rec["IP"])
        if not windows:
            return None
        # AdGuard writes nanoseconds and either Z or an offset; keep microseconds.
        stamp = rec["T"]
        head, _, frac = stamp.partition(".")
        if frac:
            digits = len(frac) - len(frac.lstrip("0123456789"))
            stamp = f"{head}.{frac[:digits][:6].ljust(6, '0')}{frac[digits:]}"
        ts = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        day = ts.astimezone(LOCAL_TZ).date()
        if not any(start <= day and (end is None or day <= end) for start, end in windows):
            return None
        return (ts, rec["IP"], rec["QH"].lower().rstrip("."), rec["QT"],
                bool((rec.get("Result") or {}).get("IsFiltered")), bool(rec.get("Cached")))
    except (ValueError, KeyError, TypeError, AttributeError):
        return None


@op(out=Out(Nothing))
def seed_dns_devices(context) -> None:
    """Load the device list and domain categories, so CSV edits apply on the next run."""
    _run_dbt(get_dagster_logger(), f"""
        set -euo pipefail
        cd {DBT_PROJECT_DIR}
        mkdir -p {DBT_ARTIFACTS_DIR}/dns_activity/logs {DBT_ARTIFACTS_DIR}/dns_activity/target
        dbt seed \\
            --profiles-dir {DBT_PROFILES_DIR} \\
            --target-path {DBT_ARTIFACTS_DIR}/dns_activity/target \\
            --log-path {DBT_ARTIFACTS_DIR}/dns_activity/logs \\
            --select dns_client_devices dns_domain_categories
    """)


@op(
    required_resource_keys={"postgres"},
    ins={"start": In(Nothing)},
    out=Out(Nothing),
    config_schema={"full_rescan": Field(bool, default_value=False,
                                        description="Re-read the whole log, ignoring saved offsets")},
)
def load_dns_queries(context) -> None:
    log = get_dagster_logger()
    pg: PostgresResource = context.resources.postgres
    log_dir = Path(os.environ.get("ADGUARD_LOG_DIR", "/adguard"))
    if not (log_dir / "querylog.json").exists():
        raise Exception(f"{log_dir}/querylog.json not found; is the AdGuard data directory mounted?")

    pg.execute(DDL)
    devices: dict = {}
    for r in pg.fetch_all("SELECT ip, valid_from, valid_to FROM seeds.dns_client_devices"):
        devices.setdefault(r["ip"], []).append((r["valid_from"], r["valid_to"]))
    offsets = {r["inode"]: r["byte_offset"] for r in pg.fetch_all(
        f"SELECT inode, byte_offset FROM {SCHEMA}.dns_ingest_state")}

    for name in LOG_FILES:
        path = log_dir / name
        if not path.exists():
            continue
        with path.open("rb") as fh:
            st = os.fstat(fh.fileno())
            pos = 0 if context.op_config["full_rescan"] else offsets.get(st.st_ino, 0)
            if pos > st.st_size:   # truncated, or the inode was reused
                pos = 0
            fh.seek(pos)
            read = kept = 0
            rows: list[tuple] = []
            for line in fh:
                if not line.endswith(b"\n"):   # AdGuard is mid-write; pick it up next run
                    break
                pos += len(line)
                read += 1
                row = parse_line(line, devices)
                if row:
                    rows.append(row)
                    kept += 1
                if len(rows) >= BATCH:
                    pg.execute_many(INSERT, rows)
                    pg.execute(SAVE_STATE, (st.st_ino, pos))
                    rows = []
            if rows:
                pg.execute_many(INSERT, rows)
            pg.execute(SAVE_STATE, (st.st_ino, pos))
        log.info("%s: read %d new lines, kept %d for %d monitored IPs", name, read, kept, len(devices))


@op(ins={"start": In(Nothing)})
def dbt_build_dns_activity(context) -> None:
    """Rebuild the DNS activity models (tag:dns_activity)."""
    _run_dbt(get_dagster_logger(), f"""
        set -euo pipefail
        cd {DBT_PROJECT_DIR}
        dbt build \\
            --profiles-dir {DBT_PROFILES_DIR} \\
            --target-path {DBT_ARTIFACTS_DIR}/dns_activity/target \\
            --log-path {DBT_ARTIFACTS_DIR}/dns_activity/logs \\
            --select "tag:dns_activity"
    """)


@job(tags={"domain": "screen_time"})
def dns_activity_job():
    dbt_build_dns_activity(start=load_dns_queries(start=seed_dns_devices()))
