"""Replay landed batch files into another environment, one day at a time.

    python replay_batches.py --source ../Pipeline/landing --start 2026-01-01 --end 2027-01-30 \
        --api-url http://127.0.0.1:8100 --log generated-data/prod-load.log

Production receives the same bytes that development published: each file
goes through the target environment's ingestion API, which lands it and
triggers that environment's Airflow. The script waits for each DAG run to end
before it sends the next day, because the volume check compares a batch with
the days published before it. It stops at the first run that is not a
success, so a failure never hides behind later days.

Safe to run again: a file the API already holds comes back as
``already_landed``, a day whose run already succeeded is skipped without
waiting, and a day whose run failed gets a retry run from the API. Airflow is read from ``AIRFLOW_API_URL``, ``AIRFLOW_API_USERNAME``,
and ``AIRFLOW_API_PASSWORD`` or ``AIRFLOW_API_PASSWORD_FILE``, like the
ingestion API.
"""

from argparse import ArgumentParser
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import sys
import time
from typing import Callable
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from airflow_trigger import AirflowNotifier, notifier_from_env, run_ids_for

FINISHED = {"success", "failed"}


def batch_files(source: Path, start: date, end: date) -> list[Path]:
    """The landed file of every day from start to end, in order.

    A missing day stops the replay before anything is sent: a gap would change
    the comparable history of every later day.
    """
    if end < start:
        raise ValueError(f"--end {end} is before --start {start}.")
    files, missing = [], []
    day = start
    while day <= end:
        path = source / f"authorizations-{day.isoformat()}.json"
        (files if path.is_file() else missing).append(path)
        day += timedelta(days=1)
    if missing:
        names = ", ".join(path.name for path in missing[:5])
        more = f" and {len(missing) - 5} more" if len(missing) > 5 else ""
        raise FileNotFoundError(f"Missing in {source}: {names}{more}. Nothing was sent.")
    return files


@dataclass
class AirflowRuns:
    """Reads DAG run states through the Airflow REST API."""

    notifier: AirflowNotifier
    opener: Callable = urlopen
    _token: str | None = None

    def state(self, dag_run_id: str) -> str | None:
        path = (f"/api/v2/dags/{quote(self.notifier.dag_id, safe='')}"
                f"/dagRuns/{quote(dag_run_id, safe='')}")
        try:
            return self._get(path).get("state")
        except HTTPError as error:
            if error.code == 404:
                return None
            if error.code == 401:
                self._token = None
            raise

    def _get(self, path: str) -> dict:
        if self._token is None:
            request = Request(
                self.notifier.base_url.rstrip("/") + "/auth/token",
                data=json.dumps({"username": self.notifier.username,
                                 "password": self.notifier.password}).encode(),
                headers={"Content-Type": "application/json"}, method="POST",
            )
            with self.opener(request, timeout=15) as response:
                self._token = json.loads(response.read())["access_token"]
        request = Request(self.notifier.base_url.rstrip("/") + path, headers={
            "Authorization": f"Bearer {self._token}", "Accept": "application/json",
        })
        with self.opener(request, timeout=15) as response:
            return json.loads(response.read())


def current_run(runs: AirflowRuns, batch_id: str, content_sha256: str) -> tuple[str, str | None]:
    """The latest run of a landed content and its state. A failed run is
    followed by its retry run when the API started one (an identical resend
    after a failure)."""
    run_ids = run_ids_for(batch_id, content_sha256)
    run_id, state = run_ids[0], runs.state(run_ids[0])
    for retry in run_ids[1:]:
        if state != "failed":
            break
        retry_state = runs.state(retry)
        if retry_state is None:
            break
        run_id, state = retry, retry_state
    return run_id, state


def send_batch(api_url: str, content: bytes, opener: Callable = urlopen) -> tuple[int, dict]:
    request = Request(api_url.rstrip("/") + "/batches", data=content, method="POST",
                      headers={"Content-Type": "application/json"})
    try:
        with opener(request, timeout=60) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, {"detail": error.read().decode("utf-8", "replace")[:500]}


def replay(files, *, api_url: str, runs: AirflowRuns, log: Callable[[str], None],
           timeout: float = 1800, poll: float = 10, sleep: Callable = time.sleep,
           clock: Callable = time.monotonic, opener: Callable = urlopen) -> int:
    """Send each file and wait for its run. Returns 0 when every day succeeded."""
    for number, path in enumerate(files, 1):
        started = clock()
        status, receipt = send_batch(api_url, path.read_bytes(), opener)
        prefix = f"[{number}/{len(files)}] {path.stem}"
        if status not in (200, 201):
            log(f"{prefix}: refused by the API (HTTP {status}): {receipt.get('detail', receipt)}")
            return 1
        if receipt["pipeline_trigger"] in ("disabled", "failed"):
            log(f"{prefix}: landed, but the Airflow trigger is {receipt['pipeline_trigger']}. "
                "Check the ingestion API settings, then run this again.")
            return 1
        run_id, state = None, None
        while clock() - started < timeout:
            run_id, state = current_run(runs, receipt["batch_id"], receipt["content_sha256"])
            if state in FINISHED:
                break
            sleep(poll)
        elapsed = clock() - started
        if state != "success":
            log(f"{prefix}: run {run_id} ended as {state or 'not started'} after {elapsed:.0f}s. "
                "Stopped: fix it in Airflow, then run this again to continue.")
            return 1
        log(f"{prefix}: {receipt['status']}, run success in {elapsed:.0f}s")
    return 0


def main(argv=None) -> int:
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", type=Path, required=True,
                        help="landing directory that holds the files to replay")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--api-url", required=True, help="the target ingestion API")
    parser.add_argument("--timeout", type=float, default=1800, help="seconds per day")
    parser.add_argument("--log", type=Path, help="also append progress to this file")
    args = parser.parse_args(argv)

    def log(line: str) -> None:
        stamped = f"{datetime.now():%Y-%m-%d %H:%M:%S} {line}"
        print(stamped, flush=True)
        if args.log:
            with args.log.open("a", encoding="utf-8") as file:
                file.write(stamped + "\n")

    files = batch_files(args.source, args.start, args.end)
    notifier = notifier_from_env()
    if not isinstance(notifier, AirflowNotifier):
        raise SystemExit("AIRFLOW_API_URL is not set: nothing to wait for. Nothing was sent.")
    log(f"Replaying {len(files)} days from {args.source} to {args.api_url} "
        f"(Airflow {notifier.base_url}).")
    code = replay(files, api_url=args.api_url, runs=AirflowRuns(notifier), log=log,
                  timeout=args.timeout)
    log("Done." if code == 0 else "Stopped.")
    return code


if __name__ == "__main__":
    sys.exit(main())
