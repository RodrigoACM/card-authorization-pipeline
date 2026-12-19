"""Notify Airflow, through its REST API, that a complete batch has landed."""

from dataclasses import dataclass
import json
import logging
import os
from typing import Literal, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)

DEFAULT_DAG_ID = "authorization_batch_bronze"

TriggerStatus = Literal["triggered", "already_triggered", "disabled", "failed"]


# How many new runs an identical replay may start after the earlier runs of the
# same content failed. Past this, the batch needs a person (or reprocess.py).
MAX_RETRY_RUNS = 5


def dag_run_id_for(batch_id: str, content_sha256: str) -> str:
    """One DAG run per landed content, so a replayed notification is idempotent."""
    return f"{batch_id}__{content_sha256[:16]}"


def run_ids_for(batch_id: str, content_sha256: str) -> list[str]:
    """The run IDs a landed content may use, in order: the first run, then one
    retry run for each earlier run that failed (``<first>__retry-<n>``)."""
    first = dag_run_id_for(batch_id, content_sha256)
    return [first] + [f"{first}__retry-{n}" for n in range(1, MAX_RETRY_RUNS + 1)]


class BatchNotifier(Protocol):
    def notify(self, batch_id: str, reference_date: str, content_sha256: str) -> TriggerStatus:
        ...


class DisabledNotifier:
    """Used when no Airflow API is configured: the batch lands without a trigger."""

    def notify(self, batch_id: str, reference_date: str, content_sha256: str) -> TriggerStatus:
        return "disabled"


@dataclass(frozen=True)
class AirflowNotifier:
    """Triggers the Bronze DAG with the batch identity in the run configuration.

    The configuration carries the batch ID and hash, never a file path, because
    the API and Airflow may see the landing directory under different paths
    (for example Windows and WSL).
    """

    base_url: str
    username: str
    password: str
    dag_id: str = DEFAULT_DAG_ID
    timeout: float = 10.0

    def notify(self, batch_id: str, reference_date: str, content_sha256: str) -> TriggerStatus:
        """Start the run for this content. When the content already has a run,
        an identical replay is a no-op, unless that run failed: then the next
        retry run is started, so resending the batch recovers a failed run.
        """
        conf = {
            "batch_id": batch_id,
            "reference_date": reference_date,
            "content_sha256": content_sha256,
        }
        try:
            token = self._post("/auth/token", {
                "username": self.username, "password": self.password,
            })["access_token"]
            failed_run = None
            for dag_run_id in run_ids_for(batch_id, content_sha256):
                note = f"Triggered by the ingestion API when {batch_id} landed."
                if failed_run:
                    note = (f"Triggered by the ingestion API: {batch_id} was resent "
                            f"after run {failed_run} failed.")
                try:
                    self._post(self._runs_path(), {
                        "dag_run_id": dag_run_id, "logical_date": None, "conf": conf, "note": note,
                    }, token)
                    return "triggered"
                except HTTPError as error:
                    if error.code != 409:
                        raise
                state = self._run_state(dag_run_id, token)
                if state != "failed":
                    return "already_triggered"
                failed_run = dag_run_id
            logger.warning(
                "%s already failed %s times; not triggering again (use reprocess.py).",
                batch_id, MAX_RETRY_RUNS + 1,
            )
            return "failed"
        except HTTPError as error:
            logger.warning("Airflow rejected the trigger for %s: HTTP %s", batch_id, error.code)
            return "failed"
        except (URLError, OSError, ValueError, KeyError) as error:
            logger.warning("Could not trigger Airflow for %s: %s", batch_id, error)
            return "failed"

    def _runs_path(self) -> str:
        return f"/api/v2/dags/{quote(self.dag_id, safe='')}/dagRuns"

    def _run_state(self, dag_run_id: str, token: str) -> str | None:
        """The state of an existing run; None when it cannot be read, which
        counts as a live run (an identical replay never starts a second one)."""
        request = Request(
            self.base_url.rstrip("/") + f"{self._runs_path()}/{quote(dag_run_id, safe='')}",
            headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read() or b"{}").get("state")
        except (HTTPError, URLError, OSError, ValueError) as error:
            logger.warning("Could not read the state of run %s: %s", dag_run_id, error)
            return None

    def _post(self, path: str, payload: dict, token: str | None = None) -> dict:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        request = Request(
            self.base_url.rstrip("/") + path,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urlopen(request, timeout=self.timeout) as response:
            return json.loads(response.read() or b"{}")


def notifier_from_env() -> BatchNotifier:
    """Build the notifier from the environment.

    The password comes from ``AIRFLOW_API_PASSWORD`` or, so that it never has to
    be typed or copied, from ``AIRFLOW_API_PASSWORD_FILE``: the JSON file in
    which Airflow's simple auth manager stores generated passwords by user.
    """
    base_url = os.getenv("AIRFLOW_API_URL")
    if not base_url:
        return DisabledNotifier()
    username = os.environ["AIRFLOW_API_USERNAME"]
    password = os.getenv("AIRFLOW_API_PASSWORD")
    if password is None:
        with open(os.environ["AIRFLOW_API_PASSWORD_FILE"], encoding="utf-8") as file:
            password = json.load(file)[username]
    return AirflowNotifier(
        base_url=base_url,
        username=username,
        password=password,
        dag_id=os.getenv("AIRFLOW_BATCH_DAG_ID", DEFAULT_DAG_ID),
    )
