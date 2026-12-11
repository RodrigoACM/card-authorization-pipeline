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


def dag_run_id_for(batch_id: str, content_sha256: str) -> str:
    """One DAG run per landed content, so a replayed notification is idempotent."""
    return f"{batch_id}__{content_sha256[:16]}"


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
        dag_run_id = dag_run_id_for(batch_id, content_sha256)
        body = {
            "dag_run_id": dag_run_id,
            "logical_date": None,
            "conf": {
                "batch_id": batch_id,
                "reference_date": reference_date,
                "content_sha256": content_sha256,
            },
            "note": f"Triggered by the ingestion API when {batch_id} landed.",
        }
        try:
            token = self._post("/auth/token", {
                "username": self.username, "password": self.password,
            })["access_token"]
            self._post(f"/api/v2/dags/{quote(self.dag_id, safe='')}/dagRuns", body, token)
        except HTTPError as error:
            if error.code == 409:
                return "already_triggered"
            logger.warning("Airflow rejected the trigger for %s: HTTP %s", batch_id, error.code)
            return "failed"
        except (URLError, OSError, ValueError, KeyError) as error:
            logger.warning("Could not trigger Airflow for %s: %s", batch_id, error)
            return "failed"
        return "triggered"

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
