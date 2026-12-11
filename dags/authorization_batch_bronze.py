"""Load one landed authorization batch into Bronze, build Silver with dbt,
and decide whether the batch can be published.

The ingestion API triggers this DAG through the Airflow REST API after the
complete file is in the landing directory. The run configuration carries the
batch ID and the SHA-256 of the landed bytes.

1. ``load_bronze`` replaces the batch's Bronze rows and audits the load. A file
   that breaks its contract or manifest is rejected at once, without retries.
2. ``build_silver`` runs ``dbt build``: seeds, Silver models, and the critical
   tests. A failed test stops the run; a lost connection is retried.
3. ``evaluate_quality`` records the decision in ``audit.batch_quality_results``.
   A rejected batch is quarantined, emailed, and skips publication.
4. ``ready_for_publication`` marks the gate that Gold will use.

Every task retries transient errors three times with exponential backoff.
After the last attempt fails, an email goes to the local test SMTP inbox.

Runtime settings on the Airflow side:

- ``AUTH_LANDING_DIR``: the landing directory as Airflow sees it.
- ``AUTH_PIPELINE_CONN_ID``: Airflow connection to the target PostgreSQL
  database, ``authorization_pipeline_dev`` by default.
- ``AUTH_DBT_BIN``: the dbt executable, when it is not on the PATH.
- ``AUTH_SMTP_HOST``, ``AUTH_SMTP_PORT``, ``AUTH_ALERT_TO``: the test SMTP server.
"""

from datetime import timedelta

from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import Param, dag, get_current_context, task

from pipeline_common import DEFAULT_ARGS, REPOSITORY, RejectedBatch, connect, landing_dir

DAG_ID = "authorization_batch_bronze"


@dag(
    dag_id=DAG_ID,
    schedule=None,
    catchup=False,
    max_active_tasks=4,
    default_args=DEFAULT_ARGS,
    tags=["authorizations", "bronze", "silver"],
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

        env = dbt_environment(**connection_settings())
        with connect() as conn:
            try:
                output = run_build(conn, env)
            except DbtFailure as error:
                # A failed critical test or model is not transient.
                raise AirflowFailException(str(error)) from error
        print(output[-4000:])
        return load

    @task.short_circuit(execution_timeout=timedelta(minutes=5))
    def evaluate_quality(load: dict) -> bool:
        from bronze import code_revision
        from notifications import send_notification
        from quality import StaleLoad, record_quality_result, rejection_notification

        context = get_current_context()
        with connect() as conn:
            try:
                outcome = record_quality_result(
                    conn,
                    load["batch_id"],
                    load["load_id"],
                    dag_id=DAG_ID,
                    dag_run_id=context["dag_run"].run_id,
                    revision=code_revision(REPOSITORY),
                )
            except StaleLoad as error:
                raise AirflowSkipException(str(error)) from error
        print(
            f"{outcome.batch_id}: {outcome.outcome}, reasons={list(outcome.rejection_reasons)}, "
            f"decline_rate={outcome.decline_rate}, missing_hours={list(outcome.missing_hours)}"
        )
        if not outcome.accepted:
            try:
                send_notification(rejection_notification(outcome))
            except Exception as error:  # The decision is already audited.
                print(f"Could not send the rejected load email: {error}")
        return outcome.accepted

    @task
    def ready_for_publication(load: dict) -> dict:
        # Gold publication arrives in the next stage. Reaching this task means
        # the batch passed the critical tests and its quality decision is accepted.
        return load

    load = load_bronze()
    silver = build_silver(load)
    evaluate_quality(silver) >> ready_for_publication(silver)


authorization_batch_bronze_dag = authorization_batch_bronze()
