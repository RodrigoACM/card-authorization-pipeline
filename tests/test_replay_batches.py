from datetime import date
import json
from pathlib import Path
import tempfile
import unittest

from airflow_trigger import dag_run_id_for
from replay_batches import batch_files, replay


class FakeRuns:
    def __init__(self, states):
        self.states = states
        self.asked = []

    def state(self, run_id):
        self.asked.append(run_id)
        sequence = self.states.get(run_id, [None])
        return sequence.pop(0) if len(sequence) > 1 else sequence[0]


class FakeResponse:
    def __init__(self, status, body):
        self.status, self.body = status, body

    def read(self):
        return json.dumps(self.body).encode()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def receipt(batch_id, digest, status="landed", trigger="triggered"):
    return {"batch_id": batch_id, "content_sha256": digest, "status": status,
            "pipeline_trigger": trigger}


class BatchFilesTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.source = Path(self.directory.name)

    def tearDown(self):
        self.directory.cleanup()

    def test_lists_every_day_in_order(self):
        for day in ("2026-01-02", "2026-01-01", "2026-01-03"):
            (self.source / f"authorizations-{day}.json").write_text("{}")
        files = batch_files(self.source, date(2026, 1, 1), date(2026, 1, 3))
        self.assertEqual([p.stem for p in files], [
            "authorizations-2026-01-01", "authorizations-2026-01-02", "authorizations-2026-01-03",
        ])

    def test_a_gap_stops_before_anything_is_sent(self):
        (self.source / "authorizations-2026-01-01.json").write_text("{}")
        with self.assertRaisesRegex(FileNotFoundError, "authorizations-2026-01-02.json"):
            batch_files(self.source, date(2026, 1, 1), date(2026, 1, 2))

    def test_end_before_start_is_refused(self):
        with self.assertRaises(ValueError):
            batch_files(self.source, date(2026, 1, 2), date(2026, 1, 1))


class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.files = []
        for day in ("2026-01-01", "2026-01-02"):
            path = Path(self.directory.name) / f"authorizations-{day}.json"
            path.write_bytes(day.encode())
            self.files.append(path)
        self.sent = []
        self.lines = []
        self.now = 0.0

    def tearDown(self):
        self.directory.cleanup()

    def opener(self, responses):
        def open_(request, timeout):
            self.sent.append((request.full_url, request.data))
            status, body = responses.pop(0)
            return FakeResponse(status, body)
        return open_

    def sleep(self, seconds):
        self.now += seconds

    def run_replay(self, responses, runs, timeout=100):
        return replay(self.files, api_url="http://127.0.0.1:8100/", runs=runs,
                      log=self.lines.append, timeout=timeout, poll=10, sleep=self.sleep,
                      clock=lambda: self.now, opener=self.opener(responses))

    def test_sends_the_same_bytes_and_waits_for_each_run(self):
        first = dag_run_id_for("authorizations-2026-01-01", "a" * 64)
        second = dag_run_id_for("authorizations-2026-01-02", "b" * 64)
        runs = FakeRuns({first: [None, "running", "success"], second: ["success"]})
        code = self.run_replay([
            (201, receipt("authorizations-2026-01-01", "a" * 64)),
            (200, receipt("authorizations-2026-01-02", "b" * 64, "already_landed",
                          "already_triggered")),
        ], runs)
        self.assertEqual(code, 0)
        self.assertEqual(self.sent, [
            ("http://127.0.0.1:8100/batches", b"2026-01-01"),
            ("http://127.0.0.1:8100/batches", b"2026-01-02"),
        ])
        self.assertEqual(runs.asked, [first, first, first, second])
        self.assertIn("run success", self.lines[-1])

    def test_a_failed_run_stops_before_the_next_day(self):
        first = dag_run_id_for("authorizations-2026-01-01", "a" * 64)
        code = self.run_replay([(201, receipt("authorizations-2026-01-01", "a" * 64))],
                               FakeRuns({first: ["failed"]}))
        self.assertEqual(code, 1)
        self.assertEqual(len(self.sent), 1)
        self.assertIn("failed", self.lines[-1])

    def test_waits_for_the_retry_run_after_a_failed_run(self):
        first = dag_run_id_for("authorizations-2026-01-01", "a" * 64)
        retry = f"{first}__retry-1"
        second = dag_run_id_for("authorizations-2026-01-02", "b" * 64)
        runs = FakeRuns({first: ["failed"], retry: ["running", "success"], second: ["success"]})
        code = self.run_replay([
            (200, receipt("authorizations-2026-01-01", "a" * 64, "already_landed", "triggered")),
            (201, receipt("authorizations-2026-01-02", "b" * 64)),
        ], runs)
        self.assertEqual(code, 0)
        self.assertEqual(runs.asked, [first, retry, first, retry, second])

    def test_a_run_that_never_ends_times_out(self):
        first = dag_run_id_for("authorizations-2026-01-01", "a" * 64)
        code = self.run_replay([(201, receipt("authorizations-2026-01-01", "a" * 64))],
                               FakeRuns({first: ["running"]}), timeout=30)
        self.assertEqual(code, 1)
        self.assertIn("running", self.lines[-1])

    def test_an_api_refusal_stops(self):
        code = self.run_replay([(409, {"detail": "conflict"})], FakeRuns({}))
        self.assertEqual(code, 1)
        self.assertIn("HTTP 409", self.lines[-1])

    def test_a_missing_trigger_stops(self):
        code = self.run_replay(
            [(201, receipt("authorizations-2026-01-01", "a" * 64, trigger="disabled"))],
            FakeRuns({}))
        self.assertEqual(code, 1)
        self.assertIn("disabled", self.lines[-1])


if __name__ == "__main__":
    unittest.main()
