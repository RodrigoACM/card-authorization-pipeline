"""Load one landed authorization batch into Bronze, build Silver with dbt,
and decide whether the batch can be published.

The ingestion API triggers this DAG through the Airflow REST API after the
complete file is in the landing directory. The run configuration carries the
batch ID and the SHA-256 of the landed bytes.

1. ``load_bronze`` replaces the batch's Bronze rows and audits the load. A file
   that breaks its contract or manifest is rejected at once, without retries.
2. ``build_silver`` runs ``dbt build``: seeds, Silver models, and the critical
   tests. A failed test stops the run; a lost connection is retried. It then
   reconciles the load (manifest, Bronze, Silver plus quarantine) in
   ``audit.batch_reconciliation``; a mismatch fails the run unpublished.
3. ``evaluate_quality`` records the decision in ``audit.batch_quality_results``
   and branches on it:

   - ``accepted``: straight to publication.
   - ``rejected``: quarantined, emailed, and publication is skipped.
   - ``pending_review``: valid data with low volume (at most 30% of the
     expected volume). A "Pending review" email links to ``review_low_volume``.

   A retried attempt reuses the decision its run already recorded and emails
   nothing again. A backfill of bytes a reviewer already answered reuses that
   answer instead of asking again.

4. ``review_low_volume`` waits in the Airflow UI (Required Actions) until a
   reviewer chooses Approve or Reject, with an optional comment.
5. ``record_review`` writes the answer to ``audit.batch_reviews`` and the final
   decision to ``audit.batch_quality_results``. A rejection is emailed and
   skips publication. A retried attempt finds the answer it already recorded.
6. ``ready_for_publication`` is the gate: only an accepted batch passes.
7. ``publish_gold`` runs ``dbt build`` for the Gold models and their tests,
   reads the day's decline rate against the rule in effect on its reference
   date, and audits the publication in ``audit.batch_publications``. A decline
   rate above the threshold is published with an "Operational anomaly
   published" email (recorded as suppressed, not sent, when the run is a
   backfill or an earlier run already emailed it for the same bytes); it never
   blocks publication. Before the audit, Gold is
   reconciled with Silver; a mismatch fails the task.
8. ``refresh_tableau_extract`` rebuilds the Tableau extract (one Hyper file
   with the report and pipeline-health views) at the end of every run,
   published or not, so the dashboards show rejected and pending days too.
   The new file is checked against its contract and its daily totals against
   Gold before it replaces the published one. Tableau never connects to
   PostgreSQL.

Every task retries transient errors three times with exponential backoff.
After the last attempt fails, an email goes to the local test SMTP inbox.

Runtime settings on the Airflow side:

- ``AUTH_LANDING_DIR``: the landing directory as Airflow sees it.
- ``AUTH_PIPELINE_CONN_ID``: Airflow connection to the target PostgreSQL
  database, ``authorization_pipeline_dev`` by default.
- ``AUTH_DBT_BIN``: the dbt executable, when it is not on the PATH.
- ``AUTH_TABLEAU_EXTRACT``: the Hyper file Tableau opens,
  ``tableau/data/card_authorizations.hyper`` in the repository by default.
- ``AUTH_SMTP_HOST``, ``AUTH_SMTP_PORT``, ``AUTH_ALERT_TO``: the test SMTP server.
- ``AUTH_AIRFLOW_UI_URL``: base URL of the Airflow UI for the review link in
  the email, ``http://localhost:8080`` by default.

The review step needs Airflow 3.1 or later (human-in-the-loop operators) and a
running triggerer, which ``airflow standalone`` starts.
"""

from datetime import timedelta
import os

from airflow.providers.standard.operators.hitl import HITLOperator
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import Param, dag, get_current_context, task

from pipeline_common import DEFAULT_ARGS, REPOSITORY, RejectedBatch, connect, landing_dir

DAG_ID = "authorization_batch_bronze"
REVIEW_TASK_ID = "review_low_volume"
REVIEW_BODY = """\
**{{ params.batch_id }}** reconciles with its manifest, but its volume is low.

{% set q = ti.xcom_pull(task_ids='evaluate_quality', key='quality') %}
| | |
|---|---|
| Reference date | {{ q.reference_date }} |
| Load ID | {{ q.load_id }} |
| Total volume | {{ "{:,}".format(q.total_volume) }} authorizations |
| Expected volume | {{ "{:,.0f}".format(q.expected_volume) }} (median of the {{ q.baseline_days }} previous {{ q.comparison_group }} days) |
| Volume ratio | {{ "%.1f"|format(q.volume_ratio * 100) }}% of expected (review threshold: 30%) |

**Approve** publishes the batch as it is. **Reject** keeps it unpublished; the
previous published output remains available. Either answer is recorded in
`audit.batch_reviews`. All data is fictional.
"""


@dag(
    dag_id=DAG_ID,
    schedule=None,
    catchup=False,
    max_active_tasks=4,
    default_args=DEFAULT_ARGS,
    tags=["authorizations", "bronze", "silver", "gold"],
    params={
        "batch_id": Param(
            type="string",
            pattern=r"^authorizations-[0-9]{4}-[0-9]{2}-[0-9]{2}$",
            description="Landed batch to load, such as authorizations-2026-01-02.",
        ),
        "reference_date": Param(None, type=["null", "string"]),
        "content_sha256": Param(
            None,
            type=["null", "string"],
            description="Hash announced by the ingestion API. Leave empty for a manual reload.",
        ),
        "backfill": Param(
            False,
            type="boolean",
            description="Reprocessing a day on purpose: a decline alert is recorded as "
                        "suppressed instead of emailed again.",
        ),
    },
    doc_md=__doc__,
)
def authorization_batch_bronze():
    @task(execution_timeout=timedelta(minutes=10))
    def load_bronze() -> dict:
        from bronze import BatchIntegrityError, code_revision, run_bronze_load

        context = get_current_context()
        params = context["params"]
        with connect() as conn:
            try:
                result = run_bronze_load(
                    conn,
                    landing_dir(),
                    params["batch_id"],
                    dag_id=DAG_ID,
                    dag_run_id=context["dag_run"].run_id,
                    expected_sha256=params.get("content_sha256"),
                    revision=code_revision(REPOSITORY),
                )
            except BatchIntegrityError as error:
                raise RejectedBatch(str(error)) from error
        return {
            "load_id": result.load_id,
            "batch_id": result.batch_id,
            "row_count": result.row_count,
            "authorization_count": result.authorization_count,
        }

    @task(execution_timeout=timedelta(minutes=30))
    def build_silver(load: dict) -> dict:
        from pipeline_common import connection_settings
        from quality import DbtFailure, build_silver as run_build, dbt_environment

        from reconciliation import ReconciliationError, StaleLoad, reconcile

        env = dbt_environment(**connection_settings())
        with connect() as conn:
            try:
                output = run_build(conn, env)
            except DbtFailure as error:
                # A failed critical test or model is not transient.
                raise AirflowFailException(str(error)) from error
            print(output[-4000:])
            try:
                layers = reconcile(
                    conn, "silver", load["batch_id"], load["load_id"],
                    dag_id=DAG_ID, dag_run_id=get_current_context()["dag_run"].run_id,
                )
            except StaleLoad as error:
                raise AirflowSkipException(str(error)) from error
            except ReconciliationError as error:
                # Records went missing or appeared between layers: never publish.
                raise AirflowFailException(str(error)) from error
        print("Reconciled: " + ", ".join(
            f"{layer.stage} {layer.authorization_count:,}" for layer in layers
        ))
        return load

    @task.branch(execution_timeout=timedelta(minutes=5))
    def evaluate_quality(load: dict) -> list[str]:
        from bronze import code_revision
        from notifications import send_notification
        from quality import (
            StaleLoad, pending_review_notification, record_quality_result, rejection_notification,
            review_url,
        )

        context = get_current_context()
        run_id = context["dag_run"].run_id
        with connect() as conn:
            try:
                outcome = record_quality_result(
                    conn,
                    load["batch_id"],
                    load["load_id"],
                    dag_id=DAG_ID,
                    dag_run_id=run_id,
                    revision=code_revision(REPOSITORY),
                    backfill=bool(context["params"].get("backfill")),
                )
            except StaleLoad as error:
                raise AirflowSkipException(str(error)) from error
        if outcome.already_recorded:
            print("An earlier attempt of this run already recorded the decision; "
                  "no email is sent again.")
        if outcome.carried_review_id is not None:
            print(f"Backfill of unchanged content: reusing review {outcome.carried_review_id}.")
        print(
            f"{outcome.batch_id}: {outcome.outcome}, reasons={list(outcome.rejection_reasons)}, "
            f"decline_rate={outcome.decline_rate}, missing_hours={list(outcome.missing_hours)}, "
            f"volume={outcome.total_volume}, expected={outcome.expected_volume}, "
            f"ratio={outcome.volume_ratio}"
        )
        context["ti"].xcom_push(key="quality", value={
            "reference_date": outcome.reference_date.isoformat(),
            "load_id": outcome.load_id,
            "outcome": outcome.outcome,
            "total_volume": outcome.total_volume,
            "expected_volume": outcome.expected_volume,
            "volume_ratio": outcome.volume_ratio,
            "baseline_days": outcome.baseline_days,
            "comparison_group": outcome.comparison_group,
        })
        if outcome.accepted:
            return ["ready_for_publication"]
        if outcome.already_recorded or outcome.carried_review_id is not None:
            return [REVIEW_TASK_ID] if outcome.pending_review else []
        if outcome.pending_review:
            notification = pending_review_notification(
                outcome,
                review_url(
                    os.getenv("AUTH_AIRFLOW_UI_URL", "http://localhost:8080"),
                    DAG_ID, run_id, REVIEW_TASK_ID,
                ),
            )
        else:
            notification = rejection_notification(outcome)
        try:
            send_notification(notification)
        except Exception as error:  # The decision is already audited.
            print(f"Could not send the {notification.kind} email: {error}")
        return [REVIEW_TASK_ID] if outcome.pending_review else []

    review_low_volume = HITLOperator(
        task_id=REVIEW_TASK_ID,
        subject="Low volume: approve or reject {{ params.batch_id }}",
        body=REVIEW_BODY,
        options=["Approve", "Reject"],
        params={
            "comment": Param(
                None, type=["null", "string"], description="Optional note kept in the audit.",
            ),
        },
        # Waits for a person, however long it takes; nothing to retry.
        retries=0,
    )

    @task.short_circuit(execution_timeout=timedelta(minutes=5))
    def record_review(load: dict) -> bool:
        from bronze import code_revision
        from notifications import send_notification
        from quality import (
            APPROVE, ReviewNotPending, StaleLoad, record_review_decision,
            review_rejection_notification,
        )

        context = get_current_context()
        answer = context["ti"].xcom_pull(task_ids=REVIEW_TASK_ID)
        user = answer.get("responded_by_user") or {}
        reviewer = user.get("name") or user.get("id")
        params_input = answer.get("params_input") or {}
        with connect() as conn:
            try:
                outcome = record_review_decision(
                    conn,
                    load["batch_id"],
                    load["load_id"],
                    approved=answer["chosen_options"] == [APPROVE],
                    reviewer=reviewer,
                    reviewer_id=None if user.get("id") is None else str(user["id"]),
                    comment=params_input.get("comment"),
                    responded_at=answer.get("responded_at"),
                    dag_id=DAG_ID,
                    dag_run_id=context["dag_run"].run_id,
                    revision=code_revision(REPOSITORY),
                )
            except (StaleLoad, ReviewNotPending) as error:
                raise AirflowSkipException(str(error)) from error
        print(f"{outcome.batch_id}: {outcome.outcome} by {reviewer}")
        if outcome.already_recorded:
            print("An earlier attempt of this run already recorded the answer; "
                  "no email is sent again.")
        elif not outcome.accepted:
            try:
                send_notification(review_rejection_notification(outcome, reviewer))
            except Exception as error:  # The decision is already audited.
                print(f"Could not send the rejected load email: {error}")
        return outcome.accepted

    @task(trigger_rule="none_failed_min_one_success")
    def ready_for_publication() -> dict:
        # Reaching this task means the batch passed the critical tests and its
        # latest quality decision is accepted, either directly or by a
        # reviewer. Its only upstream tasks are the two decision points, so a
        # skipped decision skips it, and publish_gold with it.
        return get_current_context()["ti"].xcom_pull(task_ids="build_silver")

    @task(execution_timeout=timedelta(minutes=30))
    def publish_gold(load: dict) -> dict:
        from bronze import code_revision
        from notifications import send_notification
        from pipeline_common import connection_settings
        from publication import audit_and_alert, publish_gold as run_publish, read_publication
        from quality import DbtFailure, StaleLoad, dbt_environment

        context = get_current_context()
        env = dbt_environment(**connection_settings())
        with connect() as conn:
            try:
                output = run_publish(conn, env)
            except DbtFailure as error:
                raise AirflowFailException(str(error)) from error
            print(output[-4000:])
            try:
                outcome = read_publication(conn, load["batch_id"], load["load_id"])
            except StaleLoad as error:
                raise AirflowSkipException(str(error)) from error
            from reconciliation import ReconciliationError, reconcile

            try:
                reconcile(
                    conn, "gold", load["batch_id"], load["load_id"],
                    dag_id=DAG_ID, dag_run_id=context["dag_run"].run_id,
                )
            except ReconciliationError as error:
                raise AirflowFailException(str(error)) from error
            backfill = bool(context["params"].get("backfill"))
            alert_status = audit_and_alert(
                conn,
                outcome,
                send_notification,
                dag_id=DAG_ID,
                dag_run_id=context["dag_run"].run_id,
                revision=code_revision(REPOSITORY),
                backfill=backfill,
            )
        print(
            f"{outcome.batch_id}: published{' (backfill)' if backfill else ''}, "
            f"decline_rate={outcome.decline_rate}, "
            f"threshold={outcome.decline_rate_threshold} ({outcome.decline_rule_version}), "
            f"alert={alert_status}"
        )
        return {
            "batch_id": outcome.batch_id,
            "reference_date": outcome.reference_date.isoformat(),
            "decline_rate": outcome.decline_rate,
            "decline_rate_threshold": outcome.decline_rate_threshold,
            "decline_rule_version": outcome.decline_rule_version,
            "alert_status": alert_status,
        }

    @task(trigger_rule="all_done", execution_timeout=timedelta(minutes=10))
    def refresh_tableau_extract() -> dict:
        from reconciliation import record
        from tableau_extract import build_extract, default_output

        context = get_current_context()
        batch_id = context["params"]["batch_id"]
        load = context["ti"].xcom_pull(task_ids="load_bronze") or {}
        output = default_output()
        with connect() as conn:
            def audit(layer):
                record(
                    conn, "tableau_extract", batch_id, load.get("load_id"), None, [layer],
                    dag_id=DAG_ID, dag_run_id=context["dag_run"].run_id,
                )

            counts = build_extract(conn, output, on_reconciled=audit)
        print(f"Tableau extract written to {output}: {counts}")
        return counts

    load = load_bronze()
    silver = build_silver(load)
    decision = evaluate_quality(silver)
    publication = ready_for_publication()
    reviewed = record_review(silver)
    decision >> [review_low_volume, publication]
    review_low_volume >> reviewed >> publication
    publish_gold(publication) >> refresh_tableau_extract()


authorization_batch_bronze_dag = authorization_batch_bronze()
