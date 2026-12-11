"""Shared helpers for the authorization DAGs: database connection, dbt
environment, retry defaults, and the failure email callback."""

from datetime import timedelta
import logging
import os
from pathlib import Path
import sys

from airflow.sdk.exceptions import AirflowFailException

REPOSITORY = Path(__file__).resolve().parents[1]
# The pipeline modules live at the repository root, next to this dags folder.
if str(REPOSITORY) not in sys.path:
    sys.path.insert(0, str(REPOSITORY))

log = logging.getLogger(__name__)


class RejectedBatch(AirflowFailException):
    """The batch itself is invalid. Fails the task at once, without retries."""


def landing_dir() -> Path:
    return Path(os.getenv("AUTH_LANDING_DIR", str(REPOSITORY / "landing")))


def connection_settings() -> dict:
    from airflow.sdk import BaseHook

    connection = BaseHook.get_connection(
        os.getenv("AUTH_PIPELINE_CONN_ID", "authorization_pipeline_dev")
    )
    return {
        "host": connection.host,
        "port": connection.port or 5432,
        "dbname": connection.schema,
        "user": connection.login,
        "password": connection.password,
    }


def connect():
    """Autocommit psycopg connection. A connection error is retryable."""
    import psycopg

    return psycopg.connect(**connection_settings(), autocommit=True, connect_timeout=10)


def notify_failure(context) -> None:
    """Email after the last attempt fails: a rejected load or a permanent failure.

    Airflow calls on_failure_callback only when no retry is left, so a
    transient error that recovers sends nothing.
    """
    from notifications import Notification, send_notification

    ti = context["ti"]
    params = context.get("params") or {}
    error = context.get("exception")
    batch_id = params.get("batch_id")
    reference_date = params.get("reference_date") or (
        batch_id.removeprefix("authorizations-") if batch_id else None
    )
    details = {
        "DAG run": context["dag_run"].run_id,
        "Task": ti.task_id,
        "Attempts": ti.try_number,
        "Error": f"{type(error).__name__}: {error}"[:2000] if error else "unknown",
    }
    if isinstance(error, RejectedBatch):
        notification = Notification(
            kind="rejected_load",
            reference_date=reference_date,
            batch_id=batch_id,
            status="rejected",
            action=(
                "The file was refused before Bronze changed, and nothing was published. The "
                "previous published output remains available. Correct the file and send it again."
            ),
            details=details,
        )
    else:
        notification = Notification(
            kind="permanent_failure",
            reference_date=reference_date,
            batch_id=batch_id,
            status="failed",
            action=(
                "Retries are exhausted and nothing was published for this run. Fix the cause, "
                "then clear the failed task in Airflow to run it again."
            ),
            details=details,
        )
    try:
        send_notification(notification)
    except Exception:  # The email must never hide the original failure.
        log.exception("Could not send the %s email for %s", notification.kind, batch_id)


DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": notify_failure,
}
