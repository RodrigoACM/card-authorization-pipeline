"""Generate one synthetic daily batch and send it through the ingestion API.

This is the same path as a real arrival: generator -> API -> landing -> Airflow.
The panel never writes to the database itself; the DAG does, through the
development connection.
"""

import csv
from datetime import date, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from generator import SCENARIOS, generate_batch, write_batch

from .config import Settings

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
    """The exact bytes generator.py writes, so a replay of a landed day matches it."""
    batch = generate_batch(day, scenario=scenario, holidays=holidays)
    with TemporaryDirectory(prefix="panel-batch-") as directory:
        path = write_batch(batch, Path(directory))
        return batch["batch_id"], path.read_bytes()


class BatchSender:
    def __init__(self, settings: Settings, post=post_json, now=datetime.now):
        self.settings = settings
        self._post = post
        self._now = now

    def send(self, reference_date: date, scenario: str = "normal", replace: bool = False) -> dict:
        self.settings.ensure_development_target()
        if scenario not in SCENARIOS:
            raise BatchRequestError(f"Unknown scenario {scenario!r}.")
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

        status, body = self._post(self.settings.ingestion_api_url.rstrip("/") + "/batches", content)
        return {
            "outcome": "sent" if status in (200, 201) else "refused",
            "batch_id": batch_id,
            "scenario": scenario,
            "http_status": status,
            "receipt": body,
            "replaced_file": str(replaced_to) if replaced_to else None,
        }

    def _move_aside(self, landed: Path) -> Path:
        """Keep the previous file, as the runbook's reload step does, instead of deleting it."""
        archive = self.settings.landing_dir.parent / "landing-replaced"
        archive.mkdir(parents=True, exist_ok=True)
        stamp = self._now().strftime("%Y%m%dT%H%M%S")
        target = archive / f"{landed.stem}.{stamp}{landed.suffix}"
        landed.rename(target)
        return target


