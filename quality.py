"""Silver build, quality decision, and the D-1 arrival check.

dbt builds Silver and runs the critical tests. This module runs dbt, turns the
result in ``silver.batch_quality`` into an audited decision for one load, and
checks every morning that the previous day arrived complete. A rejected batch
is never published. A decline spike is valid data: it never rejects a batch.
Low volume in valid data is held for a human decision (``pending_review``),
and the reviewer's answer is audited in ``audit.batch_reviews``.
"""

from dataclasses import dataclass, field
from datetime import date, timedelta
import os
from pathlib import Path
import shutil
import subprocess
from urllib.parse import quote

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


# Gold is published only after the quality decision, by publication.py.
SILVER_BUILD = ("build", "--exclude", "tag:gold")


def run_dbt_locked(conn, command: tuple[str, ...], env: dict[str, str], **run_options) -> str:
    """Run dbt while holding a session advisory lock, so concurrent DAG runs
    never rebuild the same tables at the same time."""
    conn.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (DBT_LOCK_KEY,))
    try:
        return run_dbt(command, env=env, **run_options)
    finally:
        conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (DBT_LOCK_KEY,))


def build_silver(conn, env: dict[str, str], **run_options) -> str:
    """Run ``dbt build`` for seeds, Silver, and their tests, without Gold."""
    return run_dbt_locked(conn, SILVER_BUILD, env, **run_options)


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
    total_volume: int | None = None
    expected_volume: float | None = None
    volume_ratio: float | None = None
    baseline_days: int | None = None
    comparison_group: str | None = None
    # True when an earlier attempt of the same DAG run already recorded this
    # decision: nothing is written again and no email goes out again.
    already_recorded: bool = False
    # A backfill of unchanged content reuses the earlier reviewer's answer.
    carried_review_id: int | None = None

    @property
    def accepted(self) -> bool:
        return self.outcome == "accepted"

    @property
    def pending_review(self) -> bool:
        return self.outcome == "pending_review"


LOW_VOLUME = "low_volume"
LOW_VOLUME_REJECTED = "low_volume_rejected_by_reviewer"
APPROVE = "Approve"
REJECT = "Reject"


def _float(value) -> float | None:
    return None if value is None else float(value)


def record_quality_result(
    conn, batch_id: str, load_id: int, *, dag_id: str, dag_run_id: str,
    revision: str | None = None, backfill: bool = False,
) -> QualityOutcome:
    """Read the batch's row in silver.batch_quality and audit the decision.

    Invalid data is rejected. Valid data at or below the low-volume threshold
    is held for review. Everything else is accepted.

    Idempotent per DAG run: when an earlier attempt of the same run already
    recorded a decision for this load, that decision is returned with
    ``already_recorded`` and nothing is written. In a backfill, a low-volume
    load whose content a reviewer already answered reuses that answer instead
    of asking again (``carried_review_id``).
    """
    row = conn.execute(
        """
        SELECT quality.reference_date, quality.load_id, quality.quality_status,
               quality.rejection_reasons, quality.quarantined_row_count, quality.missing_hours,
               summary.decline_rate, volume.total_volume, volume.expected_volume,
               volume.volume_ratio, volume.baseline_days, volume.comparison_group,
               coalesce(volume.is_low_volume, false)
        FROM silver.batch_quality AS quality
        LEFT JOIN silver.daily_summary AS summary ON summary.batch_id = quality.batch_id
        LEFT JOIN silver.volume_check AS volume ON volume.batch_id = quality.batch_id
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
    (
        reference_date, _, status, reasons, quarantined, missing_hours, decline_rate,
        total_volume, expected_volume, volume_ratio, baseline_days, comparison_group, low_volume,
    ) = row
    if status != "valid":
        outcome_name, reasons = "rejected", tuple(reasons)
    elif low_volume:
        outcome_name, reasons = "pending_review", (LOW_VOLUME,)
    else:
        outcome_name, reasons = "accepted", ()
    recorded = conn.execute(
        """
        SELECT outcome, rejection_reasons FROM audit.batch_quality_results
        WHERE load_id = %s AND dag_run_id = %s
        ORDER BY checked_at DESC, result_id DESC
        LIMIT 1
        """,
        (load_id, dag_run_id),
    ).fetchone()
    carried_review_id = None
    if recorded is not None:
        outcome_name, reasons = recorded[0], tuple(recorded[1])
    elif outcome_name == "pending_review" and backfill:
        earlier = earlier_review_of_same_content(conn, batch_id, load_id)
        if earlier is not None:
            carried_review_id, decision = earlier
            if decision == "approved":
                outcome_name, reasons = "accepted", ()
            else:
                outcome_name, reasons = "rejected", (LOW_VOLUME_REJECTED,)
    outcome = QualityOutcome(
        batch_id=batch_id,
        reference_date=reference_date,
        load_id=load_id,
        outcome=outcome_name,
        rejection_reasons=reasons,
        quarantined_row_count=quarantined,
        missing_hours=tuple(missing_hours),
        decline_rate=_float(decline_rate),
        total_volume=total_volume,
        expected_volume=_float(expected_volume),
        volume_ratio=_float(volume_ratio),
        baseline_days=baseline_days,
        comparison_group=comparison_group,
        already_recorded=recorded is not None,
        carried_review_id=carried_review_id,
    )
    if recorded is None:
        _insert_quality_result(
            conn, outcome, dag_id=dag_id, dag_run_id=dag_run_id, revision=revision
        )
    return outcome


def earlier_review_of_same_content(conn, batch_id: str, load_id: int) -> tuple[int, str] | None:
    """The latest reviewer answer (review_id, decision) for an earlier load of
    the batch with the same bytes as this load, or None."""
    return conn.execute(
        """
        SELECT review.review_id, review.decision
        FROM audit.batch_reviews AS review
        JOIN audit.batch_loads AS reviewed ON reviewed.load_id = review.load_id
        JOIN audit.batch_loads AS current ON current.load_id = %s
        WHERE review.batch_id = %s
            AND reviewed.content_sha256 = current.content_sha256
        ORDER BY review.recorded_at DESC, review.review_id DESC
        LIMIT 1
        """,
        (load_id, batch_id),
    ).fetchone()


def _insert_quality_result(conn, outcome: QualityOutcome, *, dag_id, dag_run_id, revision) -> None:
    conn.execute(
        """
        INSERT INTO audit.batch_quality_results (
            load_id, batch_id, reference_date, outcome, quarantined_row_count,
            rejection_reasons, decline_rate, total_volume, expected_volume, volume_ratio,
            baseline_days, comparison_group, dag_id, dag_run_id, code_revision
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            outcome.load_id, outcome.batch_id, outcome.reference_date, outcome.outcome,
            outcome.quarantined_row_count, list(outcome.rejection_reasons), outcome.decline_rate,
            outcome.total_volume, outcome.expected_volume, outcome.volume_ratio,
            outcome.baseline_days, outcome.comparison_group, dag_id, dag_run_id, revision,
        ),
    )


class ReviewNotPending(RuntimeError):
    """The batch's latest decision is not a pending review of this load."""


def record_review_decision(
    conn,
    batch_id: str,
    load_id: int,
    *,
    approved: bool,
    reviewer: str | None,
    reviewer_id: str | None = None,
    comment: str | None = None,
    responded_at=None,
    dag_id: str,
    dag_run_id: str,
    revision: str | None = None,
) -> QualityOutcome:
    """Record a reviewer's answer to a pending low-volume batch.

    Writes one row in audit.batch_reviews and a final quality decision:
    ``accepted`` when approved, ``rejected`` (low_volume_rejected_by_reviewer)
    otherwise. Raises StaleLoad when a newer load of the batch exists, and
    ReviewNotPending when the latest decision of this load is not pending.

    Idempotent per DAG run: when an earlier attempt of the same run already
    recorded the answer, that decision is returned with ``already_recorded``.
    """
    latest_load = conn.execute(
        "SELECT max(load_id) FROM audit.batch_loads WHERE batch_id = %s AND status = 'loaded'",
        (batch_id,),
    ).fetchone()[0]
    if latest_load is not None and latest_load != load_id:
        raise StaleLoad(
            f"Load {latest_load} replaced load {load_id} of {batch_id}. "
            "This answer is not recorded; the newer load has its own decision."
        )
    reviewed = conn.execute(
        "SELECT 1 FROM audit.batch_reviews WHERE load_id = %s AND dag_run_id = %s LIMIT 1",
        (load_id, dag_run_id),
    ).fetchone()
    # After an answer of this run, read this run's final decision; otherwise
    # the batch's latest decision, which must be this load's pending review.
    scope, values = (
        ("load_id = %s AND dag_run_id = %s", (load_id, dag_run_id)) if reviewed
        else ("batch_id = %s", (batch_id,))
    )
    row = conn.execute(
        """
        SELECT outcome, load_id, reference_date, quarantined_row_count, decline_rate,
               total_volume, expected_volume, volume_ratio, baseline_days, comparison_group,
               rejection_reasons
        FROM audit.batch_quality_results
        WHERE """ + scope + """
        ORDER BY checked_at DESC, result_id DESC
        LIMIT 1
        """,
        values,
    ).fetchone()
    if reviewed and row is not None:
        return QualityOutcome(
            batch_id=batch_id,
            reference_date=row[2],
            load_id=load_id,
            outcome=row[0],
            rejection_reasons=tuple(row[10]),
            quarantined_row_count=row[3],
            missing_hours=(),
            decline_rate=_float(row[4]),
            total_volume=row[5],
            expected_volume=_float(row[6]),
            volume_ratio=_float(row[7]),
            baseline_days=row[8],
            comparison_group=row[9],
            already_recorded=True,
        )
    if row is None or row[0] != "pending_review" or row[1] != load_id:
        state = "no decision" if row is None else f"{row[0]} for load {row[1]}"
        raise ReviewNotPending(f"{batch_id} is not waiting for review of load {load_id}: {state}.")
    (
        _, _, reference_date, quarantined, decline_rate, total_volume, expected_volume,
        volume_ratio, baseline_days, comparison_group, _,
    ) = row
    decision = "approved" if approved else "rejected"
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO audit.batch_reviews (
                load_id, batch_id, reference_date, review_reason, decision, reviewer,
                reviewer_id, comment, responded_at, dag_id, dag_run_id, code_revision
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                load_id, batch_id, reference_date, LOW_VOLUME, decision, reviewer, reviewer_id,
                comment or None, responded_at, dag_id, dag_run_id, revision,
            ),
        )
        outcome = QualityOutcome(
            batch_id=batch_id,
            reference_date=reference_date,
            load_id=load_id,
            outcome="accepted" if approved else "rejected",
            rejection_reasons=() if approved else (LOW_VOLUME_REJECTED,),
            quarantined_row_count=quarantined,
            missing_hours=(),
            decline_rate=_float(decline_rate),
            total_volume=total_volume,
            expected_volume=_float(expected_volume),
            volume_ratio=_float(volume_ratio),
            baseline_days=baseline_days,
            comparison_group=comparison_group,
        )
        _insert_quality_result(
            conn, outcome, dag_id=dag_id, dag_run_id=dag_run_id, revision=revision
        )
    return outcome


def review_url(base_url: str, dag_id: str, dag_run_id: str, task_id: str) -> str:
    """Link to the task's Required Actions page in the Airflow UI."""
    return (
        f"{base_url.rstrip('/')}/dags/{quote(dag_id, safe='')}/runs/{quote(dag_run_id, safe='')}"
        f"/tasks/{quote(task_id, safe='')}/required_actions"
    )


def _volume_details(outcome: QualityOutcome) -> dict[str, object]:
    expected = "unknown" if outcome.expected_volume is None else f"{outcome.expected_volume:,.0f}"
    ratio = "unknown" if outcome.volume_ratio is None else f"{outcome.volume_ratio:.1%}"
    return {
        "Load ID": outcome.load_id,
        "Total volume": f"{outcome.total_volume:,}" if outcome.total_volume is not None else "unknown",
        "Expected volume": expected,
        "Volume ratio": ratio,
        "Comparison group": f"{outcome.comparison_group} ({outcome.baseline_days} previous days)",
    }


def pending_review_notification(outcome: QualityOutcome, url: str | None = None) -> Notification:
    details = _volume_details(outcome)
    if url:
        details["Review in Airflow"] = url
    return Notification(
        kind="pending_review",
        reference_date=outcome.reference_date.isoformat(),
        batch_id=outcome.batch_id,
        status="pending_review",
        action=(
            "The batch reconciles with its manifest, but its volume is at or below the "
            "low-volume threshold (30% of the expected volume). It was not published. Approve or reject it in the Airflow UI "
            "(Required Actions); the previous published output remains available meanwhile."
        ),
        details=details,
    )


def review_rejection_notification(outcome: QualityOutcome, reviewer: str | None) -> Notification:
    details = _volume_details(outcome)
    details["Reviewer"] = reviewer or "unknown"
    return Notification(
        kind="rejected_load",
        reference_date=outcome.reference_date.isoformat(),
        batch_id=outcome.batch_id,
        status="rejected",
        action=(
            "A reviewer rejected the low-volume batch, so it was not published. The previous "
            "published output remains available. Send a complete batch to replace it."
        ),
        details=details,
    )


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
    pending_review (low volume waiting for a reviewer), not_loaded (landed but
    without a quality decision), or missing."""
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
        if outcome == "pending_review":
            return ArrivalOutcome(
                reference_date, batch_id, "pending_review",
                "The latest load has low volume and is waiting for a reviewer in Airflow.",
                load_id,
            )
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
    "pending_review": "Nothing was published for the day yet. Approve or reject the batch in Airflow.",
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
