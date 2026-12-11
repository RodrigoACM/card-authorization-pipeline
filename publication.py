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
) -> int:
    """Audit one publication. alert_status: not_needed, sent, or send_failed."""
    return conn.execute(
        """
        INSERT INTO audit.batch_publications (
            load_id, batch_id, reference_date, total_volume, decline_rate,
            decline_rate_threshold, decline_rule_version, is_decline_alert, alert_status,
            dag_id, dag_run_id, code_revision
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING publication_id
        """,
        (
            outcome.load_id, outcome.batch_id, outcome.reference_date, outcome.total_volume,
            outcome.decline_rate, outcome.decline_rate_threshold, outcome.decline_rule_version,
            outcome.is_decline_alert, alert_status, dag_id, dag_run_id, revision,
        ),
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
