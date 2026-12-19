"""Gold publication and the decline-rate alert.

After a batch is accepted, ``publish_gold`` runs ``dbt build`` for the Gold
models (tag ``gold``) and their tests. Gold holds only batches whose latest
quality decision is accepted, so a rejected or pending batch never reaches it
and the previous published output remains available.

``read_publication`` then reads the batch's row in
``gold.fct_daily_authorizations``: the decline rate, and the threshold and rule
version in effect on the reference date, from the versioned ``alert_rules``
seed. A decline rate above the threshold is valid data: the day is published
with an alert, and an "Operational anomaly published" email goes out.
``record_publication`` audits each publication in ``audit.batch_publications``.

A backfill (a day reprocessed on purpose, see reprocess.py) publishes the same
way, but its decline alert is not emailed again: ``alert_status_for`` records
it as ``suppressed``. Any other run that republishes the same bytes after an
earlier run already emailed their alert (for example a retry run after the
first run failed at the extract) is suppressed too. The report still flags the
day.
"""

from dataclasses import dataclass
from datetime import date

from notifications import Notification
from quality import StaleLoad, run_dbt_locked

GOLD_BUILD = ("build", "--select", "tag:gold")
ALERT_TITLE = "Possible authorization issue"


class NotPublished(RuntimeError):
    """Gold has no row for the batch, so its latest decision is not accepted."""


@dataclass(frozen=True)
class PublicationOutcome:
    batch_id: str
    reference_date: date
    load_id: int
    total_volume: int
    approved_count: int
    declined_count: int
    decline_rate: float | None
    decline_rate_threshold: float
    decline_rule_version: str
    is_decline_alert: bool


def publish_gold(conn, env: dict[str, str], **run_options) -> str:
    """Build the Gold fact, dimensions, and reporting views, and test them."""
    return run_dbt_locked(conn, GOLD_BUILD, env, **run_options)


def read_publication(conn, batch_id: str, load_id: int) -> PublicationOutcome:
    row = conn.execute(
        """
        SELECT reference_date, load_id, total_count, approved_count, declined_count,
               decline_rate, decline_rate_threshold, decline_rule_version, is_decline_alert
        FROM gold.fct_daily_authorizations
        WHERE batch_id = %s
        """,
        (batch_id,),
    ).fetchone()
    if row is None:
        raise NotPublished(
            f"Gold has no row for {batch_id}: its latest quality decision is not accepted."
        )
    reference_date, published_load, total, approved, declined, rate, threshold, version, alert = row
    if published_load != load_id:
        raise StaleLoad(
            f"Gold publishes load {published_load} of {batch_id}, not load {load_id}. "
            "A newer load replaced it, and its own run reports it."
        )
    return PublicationOutcome(
        batch_id=batch_id,
        reference_date=reference_date,
        load_id=load_id,
        total_volume=total,
        approved_count=approved,
        declined_count=declined,
        decline_rate=None if rate is None else float(rate),
        decline_rate_threshold=float(threshold),
        decline_rule_version=version,
        is_decline_alert=alert,
    )


def record_publication(
    conn,
    outcome: PublicationOutcome,
    *,
    alert_status: str,
    dag_id: str,
    dag_run_id: str,
    revision: str | None = None,
    backfill: bool = False,
) -> int:
    """Audit one publication. alert_status: not_needed, sent, send_failed, or
    suppressed (a backfill republished a flagged day without emailing it)."""
    return conn.execute(
        """
        INSERT INTO audit.batch_publications (
            load_id, batch_id, reference_date, total_volume, decline_rate,
            decline_rate_threshold, decline_rule_version, is_decline_alert, alert_status,
            dag_id, dag_run_id, code_revision, is_backfill
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING publication_id
        """,
        (
            outcome.load_id, outcome.batch_id, outcome.reference_date, outcome.total_volume,
            outcome.decline_rate, outcome.decline_rate_threshold, outcome.decline_rule_version,
            outcome.is_decline_alert, alert_status, dag_id, dag_run_id, revision, backfill,
        ),
    ).fetchone()[0]


def alert_status_for(outcome: PublicationOutcome, *, backfill: bool) -> str | None:
    """not_needed, suppressed, or None when the alert email must be sent."""
    if not outcome.is_decline_alert:
        return "not_needed"
    return "suppressed" if backfill else None


def audit_and_alert(
    conn,
    outcome: PublicationOutcome,
    send,
    *,
    dag_id: str,
    dag_run_id: str,
    revision: str | None = None,
    backfill: bool = False,
    log=print,
) -> str:
    """Audit the publication and email its decline alert, once per content.

    The row is written before the email (as sent) and corrected to send_failed
    if the email fails, so a retried task finds it and never emails twice. A
    later run of the same bytes whose alert was already sent records it as
    suppressed. Returns the alert status.
    """
    existing = conn.execute(
        """
        SELECT alert_status FROM audit.batch_publications
        WHERE load_id = %s AND dag_run_id = %s
        ORDER BY publication_id DESC LIMIT 1
        """,
        (outcome.load_id, dag_run_id),
    ).fetchone()
    if existing is not None:
        log(f"An earlier attempt of this run already audited the publication "
            f"(alert {existing[0]}); nothing is sent again.")
        return existing[0]
    status = alert_status_for(outcome, backfill=backfill)
    if status is None and alert_already_sent(conn, outcome.batch_id, outcome.load_id):
        log("An earlier run already emailed the alert for these same bytes; "
            "it is recorded as suppressed.")
        status = "suppressed"
    publication_id = record_publication(
        conn, outcome, alert_status=status or "sent", dag_id=dag_id, dag_run_id=dag_run_id,
        revision=revision, backfill=backfill,
    )
    if status is not None:
        return status
    try:
        send(decline_alert_notification(outcome))
    except Exception as error:  # Publication stands; the audit says so.
        log(f"Could not send the decline alert email: {error}")
        conn.execute(
            "UPDATE audit.batch_publications SET alert_status = 'send_failed' "
            "WHERE publication_id = %s",
            (publication_id,),
        )
        return "send_failed"
    return "sent"


def alert_already_sent(conn, batch_id: str, load_id: int) -> bool:
    """True when an earlier load of the batch, with the same bytes as this
    load, already had its decline alert emailed."""
    return conn.execute(
        """
        SELECT EXISTS (
            SELECT 1
            FROM audit.batch_publications AS publication
            JOIN audit.batch_loads AS published ON published.load_id = publication.load_id
            JOIN audit.batch_loads AS current ON current.load_id = %s
            WHERE publication.batch_id = %s
                AND publication.alert_status = 'sent'
                AND publication.load_id <> current.load_id
                AND published.content_sha256 = current.content_sha256
        )
        """,
        (load_id, batch_id),
    ).fetchone()[0]


def decline_alert_notification(outcome: PublicationOutcome) -> Notification:
    if not outcome.is_decline_alert:
        raise ValueError("A decline rate within the threshold needs no alert.")
    return Notification(
        kind="anomaly_published",
        reference_date=outcome.reference_date.isoformat(),
        batch_id=outcome.batch_id,
        status="published_with_alert",
        action=(
            f"The batch is valid and was published. Its decline rate is above the threshold in "
            f"effect on {outcome.reference_date.isoformat()}, so the report title shows "
            f'"{ALERT_TITLE}". Check the response codes behind the declines.'
        ),
        details={
            "Load ID": outcome.load_id,
            "Decline rate": f"{outcome.decline_rate:.1%}",
            "Threshold": f"{outcome.decline_rate_threshold:.0%}",
            "Rule version": outcome.decline_rule_version,
            "Total volume": f"{outcome.total_volume:,}",
            "Approved": f"{outcome.approved_count:,}",
            "Declined": f"{outcome.declined_count:,}",
        },
    )
