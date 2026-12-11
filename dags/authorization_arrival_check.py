"""Check every morning that the previous day (D-1) arrived and is complete.

Runs at 07:00 in São Paulo. The check reads the audit and Silver and records
one row in ``audit.arrival_checks``:

- ``complete``: accepted with all 24 hours.
- ``incomplete``: accepted, but some hours have no records.
- ``rejected``: the latest load failed quality.
- ``not_loaded``: the file landed, or a load started, without a quality decision.
- ``missing``: no file arrived.

Anything other than ``complete`` sends a "Late or incomplete batch" email. To
check another day, trigger the DAG with ``reference_date``.
"""

from datetime import date, timedelta

from airflow.sdk import CronTriggerTimetable, Param, dag, get_current_context, task

from pipeline_common import DEFAULT_ARGS, connect, landing_dir

DAG_ID = "authorization_arrival_check"
TIMEZONE = "America/Sao_Paulo"


@dag(
    dag_id=DAG_ID,
    schedule=CronTriggerTimetable("0 7 * * *", timezone=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["authorizations", "quality"],
    params={
        "reference_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Day to check. Empty means the day before the run date in São Paulo.",
        ),
    },
    doc_md=__doc__,
)
def authorization_arrival_check():
    @task(execution_timeout=timedelta(minutes=5))
    def check_previous_day() -> dict:
        from notifications import send_notification
        from quality import arrival_notification, assess_arrival, previous_day, record_arrival_check

        context = get_current_context()
        requested = context["params"].get("reference_date")
        if requested:
            reference_date = date.fromisoformat(requested)
        else:
            run_at = context.get("logical_date") or context["dag_run"].run_after
            reference_date = previous_day(run_at.in_timezone(TIMEZONE).date())

        with connect() as conn:
            arrival = assess_arrival(conn, landing_dir(), reference_date)
            record_arrival_check(
                conn, arrival, dag_id=DAG_ID, dag_run_id=context["dag_run"].run_id
            )
        print(f"{arrival.batch_id}: {arrival.outcome}. {arrival.detail}")
        if not arrival.complete:
            send_notification(arrival_notification(arrival))
        return {"reference_date": reference_date.isoformat(), "outcome": arrival.outcome}

    check_previous_day()


authorization_arrival_check_dag = authorization_arrival_check()
