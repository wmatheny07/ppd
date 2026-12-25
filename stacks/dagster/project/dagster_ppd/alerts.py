"""
Email alerts for failing jobs.

One failed run is often a blip that the next scheduled run fixes, so an email goes out
when a job fails twice in a row, then once a day while it keeps failing. The decision
uses only the run history, so there is no extra state to store.

health_pipeline_job is left out: it already emails on every failure (its own hook).
"""
from __future__ import annotations

import html
import os
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import resend
from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunFailureSensorContext,
    RunsFilter,
    run_failure_sensor,
)
from resend.http_client_requests import RequestsClient

from .jobs.health_pipeline import ALERT_FROM, ALERT_TO

LOCAL_TZ = ZoneInfo("America/New_York")
DAGSTER_URL = "https://dagster.peakprecisiondata.com"
JOBS_WITH_OWN_ALERT = {"health_pipeline_job"}
FAILURES_BEFORE_ALERT = 2
SEND_ATTEMPTS = 3


def alert_reason(history: list[tuple[bool, datetime]]) -> str | None:
    """Why to email about the newest run, or None. history is newest first: (failed, when)."""
    streak = []
    for failed, when in history:
        if not failed:
            break
        streak.append(when)
    if len(streak) < FAILURES_BEFORE_ALERT:
        return None
    if len(streak) == FAILURES_BEFORE_ALERT:
        return f"failed {FAILURES_BEFORE_ALERT} times in a row"
    if streak[0].astimezone(LOCAL_TZ).date() != streak[1].astimezone(LOCAL_TZ).date():
        return "is still failing"
    return None


def run_history(instance, job_name: str, run_id: str) -> list[tuple[bool, datetime]]:
    """Finished runs of a job up to and including run_id, newest first."""
    records = instance.get_run_records(
        RunsFilter(job_name=job_name, statuses=[DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE]),
        limit=50,
    )
    ids = [r.dagster_run.run_id for r in records]
    records = records[ids.index(run_id):] if run_id in ids else []
    return [(r.dagster_run.status == DagsterRunStatus.FAILURE, r.create_timestamp) for r in records]


def error_summary(job_name: str, step_failures) -> str:
    """Failing steps with the end of each error message."""
    parts = []
    for event in step_failures:
        # Mail errors can quote the contents of scanned documents; keep those out of email.
        if job_name.startswith("mail_"):
            parts.append(f"{event.step_key}: see the run log")
            continue
        error = event.event_specific_data.error
        while error and error.cause:
            error = error.cause
        text = re.sub(r"\x1b?\[\d+m", "", error.message if error else "").strip()
        parts.append(f"{event.step_key}: {text[-600:]}")
    return "\n\n".join(parts) or "The run failed outside a step; see the run log."


def send_alert(job_name: str, reason: str, run_id: str, details: str) -> None:
    resend.api_key = os.environ["RESEND_API_KEY"]
    # Dagster stops a sensor after 60s, so all attempts together must fit in that.
    resend.default_http_client = RequestsClient(timeout=15)
    message = {
        "from": ALERT_FROM,
        "to": ALERT_TO,
        "subject": f"Dagster: {job_name} {reason}",
        "html": (
            f"<p><b>{html.escape(job_name)}</b> {html.escape(reason)}.</p>"
            f"<pre style='white-space:pre-wrap'>{html.escape(details)}</pre>"
            f"<p><a href='{DAGSTER_URL}/runs/{run_id}'>Open the run</a></p>"
            "<p>You'll get one reminder a day until it succeeds.</p>"
        ),
    }
    for attempt in range(1, SEND_ATTEMPTS + 1):
        try:
            # The key stops a retry after a timeout from sending a second copy.
            resend.Emails.send(message, {"idempotency_key": f"job-failure-{run_id}"})
            return
        except Exception:
            if attempt == SEND_ATTEMPTS:
                raise
            time.sleep(3)


@run_failure_sensor(default_status=DefaultSensorStatus.RUNNING, minimum_interval_seconds=60)
def job_failure_alert_sensor(context: RunFailureSensorContext):
    run = context.dagster_run
    if run.job_name in JOBS_WITH_OWN_ALERT:
        return
    reason = alert_reason(run_history(context.instance, run.job_name, run.run_id))
    if reason:
        # Not caught on purpose: a failed send then shows as a failed tick in Dagster.
        send_alert(run.job_name, reason, run.run_id,
                   error_summary(run.job_name, context.get_step_failure_events()))
        context.log.info("Emailed: %s %s", run.job_name, reason)
