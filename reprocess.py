"""Reprocess days that already landed, one at a time, as a backfill.

    bash ops/reprocess.sh dev 2026-11-27            # one day
    bash ops/reprocess.sh prod 2026-11-01 2026-11-30  # a range, in order

Each day starts a new run of the batch DAG with ``backfill = true`` and no
content hash, so it reloads the file already in the environment's landing
directory: Bronze is replaced, Silver rebuilt, quality decided again, and an
accepted day republished. Its decline alert, if any, stays on the report and in
the audit as ``suppressed``: nobody is emailed about a day reprocessed on
purpose. Rejections and low-volume reviews still email, since they need a
person.

Days run in order and the script waits for each run before the next, because
the volume check compares a day with the days published before it. It stops at
the first run that does not succeed. Run IDs are
``<batch_id>__backfill-<UTC time>``, so a backfill never collides with the run
the ingestion API started.

Airflow is read from ``AIRFLOW_API_URL``, ``AIRFLOW_API_USERNAME``, and
``AIRFLOW_API_PASSWORD`` or ``AIRFLOW_API_PASSWORD_FILE``; the landing
directory from ``AUTH_LANDING_DIR``.
"""

from __future__ import annotations

from argparse import ArgumentParser
from datetime import date, datetime, timedelta, timezone
import os
from pathlib import Path
import sys
import time
from typing import Callable
from urllib.error import HTTPError
from urllib.parse import quote

from airflow_trigger import AirflowNotifier, notifier_from_env
from replay_batches import FINISHED, AirflowRuns


def days_between(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"The end {end} is before the start {start}.")
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


def batch_id_for(day: date) -> str:
    return f"authorizations-{day.isoformat()}"


def missing_files(landing: Path, days: list[date]) -> list[str]:
    return [f"{batch_id_for(day)}.json" for day in days
            if not (landing / f"{batch_id_for(day)}.json").is_file()]


def backfill_run_id(batch_id: str, now: datetime) -> str:
    return f"{batch_id}__backfill-{now:%Y%m%dT%H%M%SZ}"


def trigger(notifier: AirflowNotifier, day: date, run_id: str) -> None:
    """Start one backfill run. Raises HTTPError when Airflow refuses it."""
    token = notifier._post("/auth/token", {
        "username": notifier.username, "password": notifier.password,
    })["access_token"]
    notifier._post(f"/api/v2/dags/{quote(notifier.dag_id, safe='')}/dagRuns", {
        "dag_run_id": run_id,
        "logical_date": None,
        "conf": {
            "batch_id": batch_id_for(day),
            "reference_date": day.isoformat(),
            "content_sha256": None,
            "backfill": True,
        },
        "note": f"Backfill of {day.isoformat()} (reprocess.py).",
    }, token)


def reprocess(days: list[date], *, notifier: AirflowNotifier, runs: AirflowRuns,
              log: Callable[[str], None], timeout: float = 1800, poll: float = 10,
              sleep: Callable = time.sleep, clock: Callable = time.monotonic,
              now: Callable = lambda: datetime.now(timezone.utc),
              start_run: Callable = trigger) -> int:
    """Run each day and wait for it. Returns 0 when every day succeeded."""
    for number, day in enumerate(days, 1):
        prefix = f"[{number}/{len(days)}] {day.isoformat()}"
        run_id = backfill_run_id(batch_id_for(day), now())
        started = clock()
        try:
            start_run(notifier, day, run_id)
        except HTTPError as error:
            log(f"{prefix}: Airflow refused the run (HTTP {error.code}). Stopped.")
            return 1
        state = None
        while clock() - started < timeout:
            state = runs.state(run_id)
            if state in FINISHED:
                break
            sleep(poll)
        elapsed = clock() - started
        if state != "success":
            log(f"{prefix}: run {run_id} ended as {state or 'not started'} after {elapsed:.0f}s. "
                "Stopped: check it in Airflow, then run the remaining days again.")
            return 1
        log(f"{prefix}: run {run_id} success in {elapsed:.0f}s")
    return 0


def main(argv=None) -> int:
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("start", type=date.fromisoformat)
    parser.add_argument("end", type=date.fromisoformat, nargs="?")
    parser.add_argument("--timeout", type=float, default=1800, help="seconds per day")
    args = parser.parse_args(argv)

    days = days_between(args.start, args.end or args.start)
    landing = Path(os.environ["AUTH_LANDING_DIR"])
    missing = missing_files(landing, days)
    if missing:
        raise SystemExit(f"Not landed in {landing}: {', '.join(missing[:5])}. Nothing was started.")
    notifier = notifier_from_env()
    if not isinstance(notifier, AirflowNotifier):
        raise SystemExit("AIRFLOW_API_URL is not set. Nothing was started.")

    def log(line: str) -> None:
        print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {line}", flush=True)

    log(f"Backfill of {len(days)} day(s) in Airflow {notifier.base_url}; "
        "decline alerts are recorded as suppressed.")
    code = reprocess(days, notifier=notifier, runs=AirflowRuns(notifier), log=log,
                     timeout=args.timeout)
    log("Done." if code == 0 else "Stopped.")
    return code


if __name__ == "__main__":
    sys.exit(main())
