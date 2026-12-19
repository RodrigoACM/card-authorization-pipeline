from datetime import date, datetime, timezone
from pathlib import Path
import tempfile
import unittest
from urllib.error import HTTPError

from airflow_trigger import AirflowNotifier
from reprocess import backfill_run_id, days_between, missing_files, reprocess

NOTIFIER = AirflowNotifier(base_url="http://127.0.0.1:8080", username="admin", password="x")


class FakeRuns:
    def __init__(self, final):
        self.final = final  # run_id prefix -> final state

    def state(self, run_id):
        return next(state for prefix, state in self.final.items() if run_id.startswith(prefix))


class ReprocessTest(unittest.TestCase):
    def run_days(self, days, final, refuse=()):
        started, lines = [], []

        def start_run(notifier, day, run_id):
            if day in refuse:
                raise HTTPError("url", 409, "conflict", None, None)
            started.append((day, run_id))

        code = reprocess(
            days, notifier=NOTIFIER, runs=FakeRuns(final), log=lines.append,
            sleep=lambda s: None, clock=iter(range(0, 10**6, 5)).__next__,
            now=lambda: datetime(2026, 12, 16, 1, 2, 3, tzinfo=timezone.utc), start_run=start_run,
        )
        return code, started, lines

    def test_days_run_in_order_with_backfill_run_ids(self):
        days = days_between(date(2026, 11, 27), date(2026, 11, 29))
        code, started, lines = self.run_days(days, {"authorizations-2026-11-": "success"})
        self.assertEqual(code, 0)
        self.assertEqual([day for day, _ in started], days)
        self.assertEqual(started[0][1], "authorizations-2026-11-27__backfill-20261216T010203Z")
        self.assertEqual(len(lines), 3)

    def test_stops_at_the_first_run_that_fails(self):
        days = days_between(date(2026, 11, 27), date(2026, 11, 29))
        code, started, lines = self.run_days(days, {
            "authorizations-2026-11-27": "success", "authorizations-2026-11-28": "failed",
            "authorizations-2026-11-29": "success",
        })
        self.assertEqual(code, 1)
        self.assertEqual(len(started), 2)
        self.assertIn("ended as failed", lines[-1])

    def test_a_refused_run_stops(self):
        code, started, lines = self.run_days([date(2026, 11, 27)], {"a": "success"},
                                             refuse={date(2026, 11, 27)})
        self.assertEqual((code, started), (1, []))
        self.assertIn("HTTP 409", lines[-1])

    def test_never_collides_with_the_ingestion_run(self):
        run_id = backfill_run_id("authorizations-2026-11-27", datetime(2026, 12, 16, tzinfo=timezone.utc))
        self.assertNotRegex(run_id, r"__[0-9a-f]{16}$")

    def test_missing_files_are_found_before_anything_starts(self):
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "authorizations-2026-11-27.json").write_text("{}")
            self.assertEqual(missing_files(Path(folder), days_between(date(2026, 11, 27), date(2026, 11, 28))),
                             ["authorizations-2026-11-28.json"])

    def test_end_before_start_is_refused(self):
        with self.assertRaises(ValueError):
            days_between(date(2026, 11, 28), date(2026, 11, 27))


if __name__ == "__main__":
    unittest.main()
