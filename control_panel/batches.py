"""Generate one synthetic daily batch and send it through the ingestion API.

This is the same path as a real arrival: generator -> API -> landing -> Airflow.
The panel never writes to the database itself; the DAG does, through the
development connection.
"""

import csv
from hashlib import sha256
from datetime import date, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from airflow_trigger import notifier_from_env
from generator import CONTRACT_SCENARIOS, RECORD_SCENARIOS, SCENARIOS, generate_batch, write_batch
from landing import write_once

from .config import Settings

DELIVERIES = ("api", "landing")

# Where each scenario is caught, shown in the panel next to the result.
EXPECTED = {
    "normal": "Published.",
    "low_volume": "Held for review in Airflow (Required Actions).",
    "zero_amount": "Quarantined in Silver and rejected, with an email. Nothing is published.",
    "high_declines": "Published; alert email only where the threshold is 60% (from 2027-02-01).",
    **{name: "Quarantined in Silver and rejected, with an email. Nothing is published."
       for name in RECORD_SCENARIOS},
    **{name: ("Via the API: refused with HTTP 422 before landing. Dropped in the landing "
              "directory: refused by load_bronze, with a rejected-load email. Nothing is published.")
       for name in CONTRACT_SCENARIOS},
}

# The demo period the pipeline covers: the 2026 history and the 2027 demo.
FIRST_DATE = date(2026, 1, 1)
LAST_DATE = date(2027, 12, 31)


class BatchRequestError(ValueError):
    pass


def load_holidays(seeds_dir: Path) -> set[date]:
    """The landed history uses the Sunday profile on the dbt holiday seed's dates."""
    with open(seeds_dir / "holidays.csv", encoding="utf-8", newline="") as file:
        return {date.fromisoformat(row["holiday_date"]) for row in csv.DictReader(file)}


def post_json(url: str, content: bytes, timeout: float = 60.0) -> tuple[int, dict]:
    request = Request(url, data=content, method="POST",
                      headers={"Content-Type": "application/json", "Accept": "application/json"})
    try:
        with urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read() or b"{}")
    except HTTPError as error:
        try:
            body = json.loads(error.read() or b"{}")
        except ValueError:
            body = {}
        return error.code, body


def render_batch(day: date, scenario: str, holidays: set[date]) -> tuple[str, bytes]:
    """The exact bytes generator.py writes, so a replay of a landed day matches it.

    The batch ID returned is always the one the reference date implies, which is
    also the landing file name, even when the scenario breaks the ID inside the file.
    """
    batch = generate_batch(day, scenario=scenario, holidays=holidays)
    with TemporaryDirectory(prefix="panel-batch-") as directory:
        path = write_batch(batch, Path(directory))
        return f"authorizations-{day.isoformat()}", path.read_bytes()


class BatchSender:
    def __init__(self, settings: Settings, post=post_json, now=datetime.now,
                 notifier_factory=notifier_from_env):
        self.settings = settings
        self._post = post
        self._now = now
        self._notifier_factory = notifier_factory

    def send(self, reference_date: date, scenario: str = "normal", replace: bool = False,
             delivery: str = "api") -> dict:
        self.settings.ensure_development_target()
        if scenario not in SCENARIOS:
            raise BatchRequestError(f"Unknown scenario {scenario!r}.")
        if delivery not in DELIVERIES:
            raise BatchRequestError(f"Unknown delivery {delivery!r}.")
        if not FIRST_DATE <= reference_date <= LAST_DATE:
            raise BatchRequestError(
                f"Choose a date between {FIRST_DATE} and {LAST_DATE}."
            )

        holidays = load_holidays(self.settings.seeds_dir)
        batch_id, content = render_batch(reference_date, scenario, holidays)
        landed = self.settings.landing_dir / f"{batch_id}.json"
        replaced_to = None
        if landed.exists() and landed.read_bytes() != content:
            if not replace:
                return {
                    "outcome": "conflict",
                    "batch_id": batch_id,
                    "message": (
                        f"{landed.name} already landed with different content. Tick "
                        "'replace the landed file' to move it aside and reload the day."
                    ),
                }
            replaced_to = self._move_aside(landed)

        result = {
            "batch_id": batch_id,
            "scenario": scenario,
            "delivery": delivery,
            "expected": EXPECTED[scenario],
            "replaced_file": str(replaced_to) if replaced_to else None,
        }
        if delivery == "landing":
            return result | self._drop_in_landing(batch_id, reference_date, content, landed)

        status, body = self._post(self.settings.ingestion_api_url.rstrip("/") + "/batches", content)
        return result | {
            "outcome": "sent" if status in (200, 201) else "refused",
            "http_status": status,
            "receipt": body,
        }

    def _drop_in_landing(self, batch_id: str, reference_date: date, content: bytes,
                         landed: Path) -> dict:
        """Place the file as if it had arrived by another channel, then notify Airflow.

        The Bronze load validates the file again, so a file that breaks the
        contract is refused there, with its audit row and email.
        """
        created = write_once(landed, content)
        digest = sha256(content).hexdigest()
        trigger = self._notifier_factory().notify(batch_id, reference_date.isoformat(), digest)
        return {
            "outcome": "landed" if created else "already_landed",
            "content_sha256": digest,
            "pipeline_trigger": trigger,
        }

    def _move_aside(self, landed: Path) -> Path:
        """Keep the previous file, as the runbook's reload step does, instead of deleting it."""
        archive = self.settings.landing_dir.parent / "landing-replaced"
        archive.mkdir(parents=True, exist_ok=True)
        stamp = self._now().strftime("%Y%m%dT%H%M%S")
        target = archive / f"{landed.stem}.{stamp}{landed.suffix}"
        landed.rename(target)
        return target


