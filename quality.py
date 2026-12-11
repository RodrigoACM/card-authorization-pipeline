"""Silver build, quality decision, and the D-1 arrival check.

dbt builds Silver and runs the critical tests. This module runs dbt, turns the
result in ``silver.batch_quality`` into an audited decision for one load, and
checks every morning that the previous day arrived complete. A rejected batch
is never published. A decline spike is valid data: it never rejects a batch.
"""

from dataclasses import dataclass, field
from datetime import date, timedelta
import os
from pathlib import Path
import shutil
import subprocess

from notifications import Notification

REPOSITORY = Path(__file__).resolve().parent
DBT_PROJECT_DIR = REPOSITORY / "dbt"
# Serializes dbt builds across concurrent DAG runs; Bronze loads stay parallel.
DBT_LOCK_KEY = "card_authorizations:dbt"
OUTPUT_TAIL_LINES = 40


class DbtFailure(RuntimeError):
    """dbt finished with a failed test or model. Retrying will not help."""


class DbtError(RuntimeError):
    """dbt stopped on an unhandled error, such as a lost connection. Retryable."""


class StaleLoad(RuntimeError):
    """Silver no longer describes this load, because a newer load replaced it."""


def dbt_environment(
    *, host: str, port: int, dbname: str, user: str, password: str | None, base=None
) -> dict[str, str]:
    """Environment for dbt's profiles.yml. The password variable uses dbt's
    DBT_ENV_SECRET_ prefix, so dbt masks it in logs."""
    env = dict(os.environ if base is None else base)
    env.update({
        "AUTH_DB_HOST": host,
        "AUTH_DB_PORT": str(port),
        "AUTH_DB_NAME": dbname,
        "AUTH_DB_USER": user,
        "DBT_ENV_SECRET_AUTH_DB_PASSWORD": password or "",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    })
    return env


def find_dbt(environ=os.environ) -> str | None:
    return environ.get("AUTH_DBT_BIN") or shutil.which("dbt")


def run_dbt(
    command: tuple[str, ...] = ("build",),
    *,
    env: dict[str, str],
    dbt_bin: str | None = None,
    project_dir: Path = DBT_PROJECT_DIR,
    runner=subprocess.run,
) -> str:
    """Run dbt and return its output. Exit code 1 means a model or test failed
    (DbtFailure); any other non-zero code is treated as transient (DbtError)."""
    executable = dbt_bin or find_dbt(env)
    if not executable:
        raise DbtError("dbt was not found. Set AUTH_DBT_BIN to the dbt executable.")
    args = [
        executable, *command,
        "--project-dir", str(project_dir), "--profiles-dir", str(project_dir),
        "--no-use-colors",
    ]
    result = runner(args, env=env, capture_output=True, text=True, timeout=3600)
    output = (result.stdout or "") + (result.stderr or "")
    if result.returncode == 0:
        return output
    tail = "\n".join(output.strip().splitlines()[-OUTPUT_TAIL_LINES:])
    if result.returncode == 1:
        raise DbtFailure(f"dbt {' '.join(command)} failed:\n{tail}")
    raise DbtError(f"dbt {' '.join(command)} stopped with exit code {result.returncode}:\n{tail}")


def build_silver(conn, env: dict[str, str], **run_options) -> str:
    """Run ``dbt build`` while holding a session advisory lock, so concurrent
    DAG runs never rebuild the Silver tables at the same time."""
    conn.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (DBT_LOCK_KEY,))
    try:
        return run_dbt(("build",), env=env, **run_options)
    finally:
        conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (DBT_LOCK_KEY,))


@dataclass(frozen=True)
class QualityOutcome:
    batch_id: str
    reference_date: date
    load_id: int
    outcome: str
    rejection_reasons: tuple[str, ...]
    quarantined_row_count: int
    missing_hours: tuple[int, ...]
    decline_rate: float | None

    @property
    def accepted(self) -> bool:
        return self.outcome == "accepted"


def record_quality_result(
    conn, batch_id: str, load_id: int, *, dag_id: str, dag_run_id: str, revision: str | None = None
) -> QualityOutcome:
    """Read the batch's row in silver.batch_quality and audit the decision."""
    row = conn.execute(
        """
        SELECT quality.reference_date, quality.load_id, quality.quality_status,
               quality.rejection_reasons, quality.quarantined_row_count, quality.missing_hours,
               summary.decline_rate
        FROM silver.batch_quality AS quality
        LEFT JOIN silver.daily_summary AS summary ON summary.batch_id = quality.batch_id
        WHERE quality.batch_id = %s
        """,
        (batch_id,),
    ).fetchone()
    if row is None or row[1] != load_id:
        current = None if row is None else row[1]
        raise StaleLoad(
            f"Silver describes load {current} of {batch_id}, not load {load_id}. "
            "A newer load replaced it, and its own run decides."
        )
    reference_date, _, status, reasons, quarantined, missing_hours, decline_rate = row
    outcome = QualityOutcome(
        batch_id=batch_id,
        reference_date=reference_date,
        load_id=load_id,
        outcome="accepted" if status == "valid" else "rejected",
        rejection_reasons=tuple(reasons),
        quarantined_row_count=quarantined,
        missing_hours=tuple(missing_hours),
        decline_rate=None if decline_rate is None else float(decline_rate),
    )
    conn.execute(
        """
        INSERT INTO audit.batch_quality_results (
            load_id, batch_id, reference_date, outcome, quarantined_row_count,
            rejection_reasons, decline_rate, dag_id, dag_run_id, code_revision
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            load_id, batch_id, reference_date, outcome.outcome, quarantined,
            list(outcome.rejection_reasons), decline_rate, dag_id, dag_run_id, revision,
        ),
    )
    return outcome


def rejection_notification(outcome: QualityOutcome) -> Notification:
    return Notification(
        kind="rejected_load",
        reference_date=outcome.reference_date.isoformat(),
        batch_id=outcome.batch_id,
        status="rejected",
        action=(
            "The batch was not published. Its records are in silver.authorization_quarantine, "
            "and the previous published output remains available. Correct the source and send "
            "the batch again."
        ),
        details={
            "Load ID": outcome.load_id,
            "Reasons": ", ".join(outcome.rejection_reasons),
            "Quarantined records": outcome.quarantined_row_count,
        },
    )


@dataclass(frozen=True)
class ArrivalOutcome:
    reference_date: date
    batch_id: str
    outcome: str
    detail: str
    load_id: int | None = None
    missing_hours: tuple[int, ...] = field(default_factory=tuple)

    @property
    def complete(self) -> bool:
        return self.outcome == "complete"


def batch_id_for(reference_date: date) -> str:
    return f"authorizations-{reference_date.isoformat()}"


def previous_day(run_date: date) -> date:
    return run_date - timedelta(days=1)


def assess_arrival(conn, landing_dir: Path, reference_date: date) -> ArrivalOutcome:
    """Classify D-1: complete, incomplete (missing hours), rejected,
    not_loaded (landed but without a quality decision), or missing."""
    batch_id = batch_id_for(reference_date)
    decision = conn.execute(
        """
        SELECT outcome, load_id, rejection_reasons
        FROM audit.batch_quality_results
        WHERE batch_id = %s
        ORDER BY checked_at DESC, result_id DESC
        LIMIT 1
        """,
        (batch_id,),
    ).fetchone()
    if decision is not None:
        outcome, load_id, reasons = decision
        if outcome == "rejected":
            return ArrivalOutcome(
                reference_date, batch_id, "rejected",
                f"The latest load was rejected: {', '.join(reasons)}.", load_id,
            )
        hours = conn.execute(
            "SELECT missing_hours FROM silver.batch_quality WHERE batch_id = %s", (batch_id,)
        ).fetchone()
        missing = tuple(hours[0]) if hours else ()
        if missing:
            return ArrivalOutcome(
                reference_date, batch_id, "incomplete",
                f"Accepted, but hours {', '.join(map(str, missing))} have no records. "
                "They are reported as missing data, not as zero volume.",
                load_id, missing,
            )
        return ArrivalOutcome(
            reference_date, batch_id, "complete", "Accepted with all 24 hours.", load_id,
        )

    last_load = conn.execute(
        """
        SELECT load_id, status, error_message
        FROM audit.batch_loads
        WHERE batch_id = %s
        ORDER BY started_at DESC, load_id DESC
        LIMIT 1
        """,
        (batch_id,),
    ).fetchone()
    if last_load is not None:
        load_id, status, error = last_load
        detail = f"The latest Bronze load is {status} and has no quality decision."
        if error:
            detail += f" Error: {error}"
        return ArrivalOutcome(reference_date, batch_id, "not_loaded", detail, load_id)
    if (landing_dir / f"{batch_id}.json").exists():
        return ArrivalOutcome(
            reference_date, batch_id, "not_loaded",
            "The file is in the landing directory, but no load started. "
            "Send the same file again to trigger the DAG.",
        )
    return ArrivalOutcome(
        reference_date, batch_id, "missing", "No file arrived for the reference date.",
    )


def record_arrival_check(conn, arrival: ArrivalOutcome, *, dag_id: str, dag_run_id: str) -> None:
    conn.execute(
        """
        INSERT INTO audit.arrival_checks (
            reference_date, outcome, batch_id, load_id, detail, dag_id, dag_run_id
        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            arrival.reference_date, arrival.outcome, arrival.batch_id, arrival.load_id,
            arrival.detail, dag_id, dag_run_id,
        ),
    )


ARRIVAL_ACTIONS = {
    "missing": "Nothing was published for the day. Generate and send the batch.",
    "not_loaded": "Nothing was published for the day. Check the Bronze DAG run, or send the file again.",
    "rejected": "Nothing was published for the day. Correct the source and send the batch again.",
    "incomplete": "The day was published. The missing hours appear as missing data in the reports.",
}


def arrival_notification(arrival: ArrivalOutcome) -> Notification:
    if arrival.complete:
        raise ValueError("A complete arrival needs no notification.")
    return Notification(
        kind="late_or_incomplete",
        reference_date=arrival.reference_date.isoformat(),
        batch_id=arrival.batch_id,
        status=arrival.outcome,
        action=ARRIVAL_ACTIONS[arrival.outcome],
        details={"Detail": arrival.detail},
    )
