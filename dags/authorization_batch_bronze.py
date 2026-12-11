"""Load one landed authorization batch into Bronze, triggered by the ingestion API.

The ingestion API triggers this DAG through the Airflow REST API after the
complete file is in the landing directory. The run configuration carries the
batch ID and the SHA-256 of the landed bytes. The DAG has no schedule: a
separate arrival check for the previous day belongs to the quality stage.

Runtime settings on the Airflow side:

- ``AUTH_LANDING_DIR``: the landing directory as Airflow sees it. Defaults to
  ``landing`` in this repository, the API's default when started from the root.
- ``AUTH_PIPELINE_CONN_ID``: Airflow connection to the target PostgreSQL
  database, ``authorization_pipeline_dev`` by default.
"""

from datetime import timedelta
import os
from pathlib import Path
import sys

from airflow.sdk import Param, dag, get_current_context, task

REPOSITORY = Path(__file__).resolve().parents[1]
# The pipeline modules live at the repository root, next to this dags folder.
if str(REPOSITORY) not in sys.path:
    sys.path.insert(0, str(REPOSITORY))

DAG_ID = "authorization_batch_bronze"


@dag(
    dag_id=DAG_ID,
    schedule=None,
    catchup=False,
    max_active_tasks=4,
    tags=["authorizations", "bronze"],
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
    @task(retries=0, execution_timeout=timedelta(minutes=10))
    def load_bronze() -> dict:
        import psycopg
        from airflow.sdk import BaseHook

        from bronze import code_revision, run_bronze_load

        context = get_current_context()
        params = context["params"]
        landing_dir = Path(os.getenv("AUTH_LANDING_DIR", str(REPOSITORY / "landing")))
        connection = BaseHook.get_connection(
            os.getenv("AUTH_PIPELINE_CONN_ID", "authorization_pipeline_dev")
        )
        with psycopg.connect(
            host=connection.host,
            port=connection.port or 5432,
            dbname=connection.schema,
            user=connection.login,
            password=connection.password,
            autocommit=True,
        ) as conn:
            result = run_bronze_load(
                conn,
                landing_dir,
                params["batch_id"],
                dag_id=DAG_ID,
                dag_run_id=context["dag_run"].run_id,
                expected_sha256=params.get("content_sha256"),
                revision=code_revision(REPOSITORY),
            )
        return {
            "load_id": result.load_id,
            "batch_id": result.batch_id,
            "row_count": result.row_count,
            "authorization_count": result.authorization_count,
        }

    load_bronze()


authorization_batch_bronze_dag = authorization_batch_bronze()
