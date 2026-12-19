"""Silver build and quality decisions.

The dbt runner and notification tests always run. The PostgreSQL tests run
only when TEST_DATABASE_URL points at a disposable database and dbt is
installed (AUTH_DBT_BIN or dbt on the PATH), as in CI. They rebuild the
bronze, audit, silver, and reference schemas there, so never point it at a
database you keep.
"""

from datetime import date
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from generator import generate_batch
from quality import (
    ArrivalOutcome, DbtError, DbtFailure, QualityOutcome, ReviewNotPending, StaleLoad,
    arrival_notification, batch_id_for, dbt_environment, find_dbt, pending_review_notification,
    previous_day, rejection_notification, review_rejection_notification, review_url, run_dbt,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
DBT_BIN = find_dbt()


def fake_runner(returncode, stdout="", stderr=""):
    calls = []

    def run(args, **kwargs):
        calls.append((args, kwargs))
        return subprocess.CompletedProcess(args, returncode, stdout, stderr)

    return run, calls


class RunDbtTest(unittest.TestCase):
    def test_success_returns_output_and_passes_project_and_profiles(self):
        runner, calls = fake_runner(0, "Completed successfully")
        output = run_dbt(env={}, dbt_bin="dbt", runner=runner)
        self.assertEqual(output, "Completed successfully")
        args = calls[0][0]
        self.assertEqual(args[:2], ["dbt", "build"])
        self.assertIn("--profiles-dir", args)

    def test_failed_test_is_permanent(self):
        runner, _ = fake_runner(1, "FAIL 1 unique_batch_quality_batch_id")
        with self.assertRaisesRegex(DbtFailure, "unique_batch_quality_batch_id"):
            run_dbt(env={}, dbt_bin="dbt", runner=runner)

    def test_unhandled_error_is_retryable(self):
        runner, _ = fake_runner(2, stderr="connection lost")
        with self.assertRaisesRegex(DbtError, "connection lost"):
            run_dbt(env={}, dbt_bin="dbt", runner=runner)

    def test_environment_marks_the_password_as_secret(self):
        env = dbt_environment(
            host="127.0.0.1", port=5432, dbname="autorizacoes_dev", user="u",
            password="p", base={},
        )
        self.assertEqual(env["DBT_ENV_SECRET_AUTH_DB_PASSWORD"], "p")
        self.assertEqual(env["AUTH_DB_NAME"], "autorizacoes_dev")


class NotificationContentTest(unittest.TestCase):
    def test_rejection_email_lists_reasons_and_quarantine(self):
        outcome = QualityOutcome(
            "authorizations-2026-04-04", date(2026, 4, 4), 7, "rejected",
            ("approved_zero_amount",), 1344, (), None,
        )
        notification = rejection_notification(outcome)
        self.assertEqual(notification.kind, "rejected_load")
        self.assertIn("approved_zero_amount", notification.body())
        self.assertIn("silver.authorization_quarantine", notification.body())

    def test_arrival_email_only_for_incomplete_days(self):
        day = date(2026, 1, 5)
        missing = ArrivalOutcome(day, batch_id_for(day), "missing", "No file arrived.")
        self.assertEqual(arrival_notification(missing).status, "missing")
        with self.assertRaises(ValueError):
            arrival_notification(ArrivalOutcome(day, batch_id_for(day), "complete", "ok"))

    def test_pending_review_email_shows_volume_and_review_link(self):
        outcome = QualityOutcome(
            "authorizations-2026-02-02", date(2026, 2, 2), 9, "pending_review",
            ("low_volume",), 0, (), 0.15, 175_000, 630_120.0, 0.277722, 5, "monday",
        )
        url = review_url(
            "http://localhost:8080/", "authorization_batch_bronze",
            "manual__2026-02-03T10:00:00+00:00", "review_low_volume",
        )
        self.assertEqual(
            url,
            "http://localhost:8080/dags/authorization_batch_bronze/runs/"
            "manual__2026-02-03T10%3A00%3A00%2B00%3A00/tasks/review_low_volume/required_actions",
        )
        body = pending_review_notification(outcome, url).body()
        self.assertIn("Pending review", body)
        self.assertIn("Status: pending_review", body)
        self.assertIn("Expected volume: 630,120", body)
        self.assertIn("Volume ratio: 27.8%", body)
        self.assertIn("monday (5 previous days)", body)
        self.assertIn(url, body)
        rejected = review_rejection_notification(
            QualityOutcome(**{**outcome.__dict__, "outcome": "rejected"}), "admin"
        )
        self.assertEqual(rejected.kind, "rejected_load")
        self.assertIn("Reviewer: admin", rejected.body())

    def test_previous_day(self):
        self.assertEqual(previous_day(date(2027, 3, 1)), date(2027, 2, 28))


def land(landing_dir: Path, batch: dict) -> None:
    (landing_dir / f"{batch['batch_id']}.json").write_text(json.dumps(batch), encoding="utf-8")


def without_hour(batch: dict, hour: int) -> dict:
    records = [row for row in batch["records"] if row["hour"] != hour]
    return batch | {
        "records": records,
        "row_count": len(records),
        "authorization_count": sum(row["authorization_count"] for row in records),
    }


@unittest.skipUnless(TEST_DATABASE_URL and DBT_BIN, "TEST_DATABASE_URL or dbt is not available")
class SilverPostgresTest(unittest.TestCase):
    """One dbt build over five fictional batches covers the quality outcomes."""

    @classmethod
    def setUpClass(cls):
        import psycopg
        from psycopg.conninfo import conninfo_to_dict

        from bronze import run_bronze_load
        from migrate import apply_migrations
        from quality import build_silver

        cls.conn = psycopg.connect(TEST_DATABASE_URL, autocommit=True)
        database = cls.conn.execute("SELECT current_database()").fetchone()[0]
        apply_migrations(cls.conn, database)
        cls.conn.execute(
            "TRUNCATE bronze.authorization_records, audit.batch_publications, audit.batch_quality_results, "
            "audit.arrival_checks, audit.batch_reviews, audit.batch_reconciliation, audit.batch_loads"
        )
        cls.landing = TemporaryDirectory()
        cls.landing_dir = Path(cls.landing.name)

        batches = {
            "normal": generate_batch(date(2026, 1, 2)),
            "good_friday": generate_batch(date(2026, 4, 3), holidays={date(2026, 4, 3)}),
            "zero_amount": generate_batch(date(2026, 4, 4), scenario="zero_amount"),
            "high_declines": generate_batch(date(2026, 5, 9), scenario="high_declines"),
            "missing_hour": without_hour(generate_batch(date(2026, 1, 6)), 3),
            "tampered": generate_batch(date(2026, 1, 7)),
            # Mondays: four normal days form the baseline of the low-volume ones.
            **{
                f"monday_{day}": generate_batch(date(2026, 1, day))
                for day in (5, 12, 19, 26)
            },
            "low_volume_approved": generate_batch(date(2026, 2, 2), scenario="low_volume"),
            "low_volume_rejected": generate_batch(date(2026, 2, 9), scenario="low_volume"),
            "monday_after": generate_batch(date(2026, 2, 16)),
            # Invalid records that pass the contract: Silver quarantines each batch.
            "duplicate_key": generate_batch(date(2026, 3, 10), scenario="duplicate_key"),
            "unknown_code": generate_batch(date(2026, 3, 11), scenario="unknown_code"),
            "status_mismatch": generate_batch(date(2026, 3, 12), scenario="status_mismatch"),
        }
        cls.batches = batches
        cls.loads = {}
        for name, batch in batches.items():
            land(cls.landing_dir, batch)
            cls.loads[name] = run_bronze_load(
                cls.conn, cls.landing_dir, batch["batch_id"],
                dag_id="test", dag_run_id=f"run-{name}",
            ).load_id
        # Bronze edited behind the loader's back no longer matches its manifest.
        cls.conn.execute(
            "DELETE FROM bronze.authorization_records WHERE batch_id = %s AND record_number = 1",
            (batches["tampered"]["batch_id"],),
        )

        info = conninfo_to_dict(TEST_DATABASE_URL)
        env = dbt_environment(
            host=info.get("host", "127.0.0.1"), port=int(info.get("port", 5432)),
            dbname=info["dbname"], user=info.get("user", ""), password=info.get("password"),
        )
        cls.env = env
        cls.dbt_output = build_silver(cls.conn, env, dbt_bin=DBT_BIN)

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        cls.landing.cleanup()

    def quality(self, name):
        return self.conn.execute(
            """
            SELECT quality_status, rejection_reasons, silver_row_count, quarantined_row_count,
                   missing_hours
            FROM silver.batch_quality WHERE batch_id = %s
            """,
            (self.batches[name]["batch_id"],),
        ).fetchone()

    def decide(self, name):
        from quality import record_quality_result

        return record_quality_result(
            self.conn, self.batches[name]["batch_id"], self.loads[name],
            dag_id="test", dag_run_id=f"run-{name}",
        )

    def test_critical_tests_pass_and_the_missing_hour_only_warns(self):
        self.assertIn("ERROR=0", self.dbt_output)
        self.assertIn("WARN 1 batch_quality_has_all_24_hours", self.dbt_output)

    def test_valid_batch_is_standardized_with_descriptions_and_calendar(self):
        status, reasons, silver_rows, quarantined, _ = self.quality("normal")
        self.assertEqual((status, reasons, quarantined), ("valid", [], 0))
        self.assertEqual(silver_rows, self.batches["normal"]["row_count"])
        row = self.conn.execute(
            """
            SELECT response_description, card_variant_label, weekday_name, is_business_day,
                   comparison_group, authorized_amount_cents = requested_amount_cents
            FROM silver.authorizations
            WHERE batch_id = %s AND response_code = '00' AND card_variant = 'Black/Infinite'
            LIMIT 1
            """,
            (self.batches["normal"]["batch_id"],),
        ).fetchone()
        self.assertEqual(row, ("Approved", "BLK/INF", "Friday", True, "friday", True))

    def test_good_friday_is_a_holiday_compared_with_sundays(self):
        row = self.conn.execute(
            """
            SELECT holiday_name, is_business_day, comparison_group
            FROM silver.daily_summary WHERE reference_date = '2026-04-03'
            """
        ).fetchone()
        self.assertEqual(row, ("Good Friday", False, "sunday_or_holiday"))

    def test_zero_amount_batch_is_quarantined_and_rejected(self):
        status, reasons, silver_rows, quarantined, _ = self.quality("zero_amount")
        self.assertEqual((status, reasons, silver_rows), ("invalid", ["approved_zero_amount"], 0))
        self.assertEqual(quarantined, self.batches["zero_amount"]["row_count"])
        outcome = self.decide("zero_amount")
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.rejection_reasons, ("approved_zero_amount",))

    def test_invalid_record_scenarios_are_quarantined_and_rejected(self):
        expected = {
            "duplicate_key": "duplicate_grain",
            "unknown_code": "unknown_response_code",
            "status_mismatch": "status_mismatch",
        }
        for name, reason in expected.items():
            with self.subTest(name=name):
                status, reasons, silver_rows, quarantined, _ = self.quality(name)
                self.assertEqual((status, silver_rows), ("invalid", 0))
                self.assertIn(reason, reasons)
                self.assertEqual(quarantined, self.batches[name]["row_count"])
                self.assertFalse(self.decide(name).accepted)

    def test_decline_spike_is_valid_data_and_never_rejected(self):
        outcome = self.decide("high_declines")
        self.assertTrue(outcome.accepted)
        self.assertGreater(outcome.decline_rate, 0.60)  # About 65%: published all the same.
        event = self.conn.execute(
            "SELECT calendar_event FROM silver.daily_summary WHERE reference_date = '2026-05-09'"
        ).fetchone()[0]
        self.assertEqual(event, "mothers_day_saturday")

    def test_bronze_that_no_longer_matches_its_manifest_is_rejected(self):
        status, reasons, *_ = self.quality("tampered")
        self.assertEqual(status, "invalid")
        self.assertIn("manifest_mismatch", reasons)

    def test_tampered_bronze_is_recorded_as_not_reconciled_but_left_to_quality(self):
        from reconciliation import reconcile

        layers = reconcile(
            self.conn, "silver", self.batches["tampered"]["batch_id"], self.loads["tampered"],
            dag_id="test", dag_run_id="reconcile-tampered",
        )
        self.assertEqual([layer.stage for layer in layers if not layer.matches], ["bronze"])
        self.assertIn("rows", layers[1].difference)
        self.assertTrue(layers[2].matches)  # Silver plus quarantine still equals Bronze.

    def test_missing_hour_is_reported_without_rejecting(self):
        status, reasons, _, _, missing_hours = self.quality("missing_hour")
        self.assertEqual((status, missing_hours), ("valid", [3]))

    def test_stale_load_is_not_decided(self):
        with self.assertRaises(StaleLoad):
            from quality import record_quality_result

            record_quality_result(
                self.conn, self.batches["normal"]["batch_id"], self.loads["normal"] + 1000,
                dag_id="test", dag_run_id="stale",
            )

    def volume(self, name):
        return self.conn.execute(
            """
            SELECT comparison_group, baseline_days, expected_volume, volume_ratio, is_low_volume
            FROM silver.volume_check WHERE batch_id = %s
            """,
            (self.batches[name]["batch_id"],),
        ).fetchone()

    def test_first_days_have_no_baseline_and_are_accepted(self):
        group, baseline_days, expected, ratio, low = self.volume("normal")
        self.assertEqual((group, baseline_days, expected, ratio, low), ("friday", 0, None, None, False))

    def test_normal_day_is_compared_with_its_weekday_group(self):
        group, baseline_days, expected, ratio, low = self.volume("monday_26")
        self.assertEqual((group, baseline_days, low), ("monday", 3, False))
        self.assertIsNone(ratio)  # Three comparable days are not enough.

    def test_low_volume_is_held_then_approved_or_rejected_by_a_reviewer(self):
        from quality import assess_arrival, record_review_decision

        group, baseline_days, expected, ratio, low = self.volume("low_volume_approved")
        mondays = sorted(self.batches[f"monday_{d}"]["authorization_count"] for d in (5, 12, 19, 26))
        self.assertEqual((group, baseline_days, low), ("monday", 4, True))
        self.assertAlmostEqual(float(expected), (mondays[1] + mondays[2]) / 2, places=1)
        self.assertLess(float(ratio), 0.30)

        pending = self.decide("low_volume_approved")
        self.assertTrue(pending.pending_review)
        self.assertEqual(pending.rejection_reasons, ("low_volume",))
        self.assertEqual(pending.total_volume, self.batches["low_volume_approved"]["authorization_count"])
        self.assertEqual(
            assess_arrival(self.conn, self.landing_dir, date(2026, 2, 2)).outcome, "pending_review"
        )
        with self.assertRaises(StaleLoad):
            record_review_decision(
                self.conn, pending.batch_id, pending.load_id + 1000, approved=True,
                reviewer="admin", dag_id="test", dag_run_id="stale",
            )

        approved = record_review_decision(
            self.conn, pending.batch_id, pending.load_id, approved=True, reviewer="admin",
            reviewer_id="admin", comment="Holiday promotion ended early.",
            dag_id="test", dag_run_id="review-approved",
        )
        self.assertTrue(approved.accepted)
        self.assertEqual(
            assess_arrival(self.conn, self.landing_dir, date(2026, 2, 2)).outcome, "complete"
        )
        with self.assertRaises(ReviewNotPending):  # A second answer is refused.
            record_review_decision(
                self.conn, pending.batch_id, pending.load_id, approved=False, reviewer="admin",
                dag_id="test", dag_run_id="review-again",
            )

        held = self.decide("low_volume_rejected")
        self.assertTrue(held.pending_review)
        self.assertEqual(held.baseline_days, 5)  # The approved day counts in the baseline.
        rejected = record_review_decision(
            self.conn, held.batch_id, held.load_id, approved=False, reviewer="admin",
            dag_id="test", dag_run_id="review-rejected",
        )
        self.assertEqual(rejected.outcome, "rejected")
        self.assertEqual(rejected.rejection_reasons, ("low_volume_rejected_by_reviewer",))
        self.assertEqual(
            assess_arrival(self.conn, self.landing_dir, date(2026, 2, 9)).outcome, "rejected"
        )

        reviews = self.conn.execute(
            """
            SELECT batch_id, decision, reviewer, comment, review_reason
            FROM audit.batch_reviews ORDER BY review_id
            """
        ).fetchall()
        self.assertEqual(reviews, [
            (pending.batch_id, "approved", "admin", "Holiday promotion ended early.", "low_volume"),
            (held.batch_id, "rejected", "admin", None, "low_volume"),
        ])
        outcomes = self.conn.execute(
            """
            SELECT outcome, rejection_reasons, volume_ratio IS NOT NULL
            FROM audit.batch_quality_results WHERE batch_id = %s AND dag_id = 'test'
            ORDER BY result_id
            """,
            (held.batch_id,),
        ).fetchall()
        self.assertEqual(outcomes, [
            ("pending_review", ["low_volume"], True),
            ("rejected", ["low_volume_rejected_by_reviewer"], True),
        ])

        # A rejected day leaves the baseline. At the first build the next
        # Monday compared with six Mondays; after a rebuild, with five.
        self.assertEqual(self.volume("monday_after")[1], 6)
        run_dbt(("build", "--select", "volume_check"), env=self.env, dbt_bin=DBT_BIN)
        self.assertEqual(self.volume("monday_after")[1], 5)

    def test_arrival_outcomes(self):
        from quality import assess_arrival, record_arrival_check

        self.decide("normal")
        self.decide("missing_hour")
        self.decide("zero_amount")
        (self.landing_dir / "authorizations-2026-01-08.json").write_text("{}")
        expected = {
            date(2026, 1, 2): "complete",
            date(2026, 1, 6): "incomplete",
            date(2026, 4, 4): "rejected",
            date(2026, 1, 8): "not_loaded",
            date(2026, 1, 9): "missing",
        }
        for day, outcome in expected.items():
            arrival = assess_arrival(self.conn, self.landing_dir, day)
            self.assertEqual(arrival.outcome, outcome, day)
            record_arrival_check(self.conn, arrival, dag_id="test", dag_run_id=f"arrival-{day}")
        self.assertEqual(
            assess_arrival(self.conn, self.landing_dir, date(2026, 1, 6)).missing_hours, (3,)
        )

    def test_backfill_records_each_missing_decision_once(self):
        from backfill_quality import backfill

        database = self.conn.execute("SELECT current_database()").fetchone()[0]
        self.conn.execute("DELETE FROM audit.batch_quality_results")
        self.decide("normal")
        with self.assertRaises(SystemExit):
            backfill(self.conn, "unrelated_db", apply=True)

        dry = backfill(self.conn, database, apply=False)
        self.assertEqual(dry["pending"], len(self.batches) - 1)
        self.assertEqual(
            self.conn.execute("SELECT count(*) FROM audit.batch_quality_results").fetchone()[0], 1
        )

        applied = backfill(self.conn, database, apply=True)
        # zero_amount, tampered, and the three invalid-record scenarios are
        # rejected, the two low-volume Mondays wait for review, and the other
        # eight are accepted.
        self.assertEqual(
            (applied["accepted"], applied["rejected"], applied["pending_review"]), (8, 5, 2)
        )
        self.assertEqual(backfill(self.conn, database, apply=True)["pending"], 0)
        dag_ids = self.conn.execute(
            "SELECT DISTINCT dag_id FROM audit.batch_quality_results WHERE batch_id <> %s",
            (self.batches["normal"]["batch_id"],),
        ).fetchall()
        self.assertEqual(dag_ids, [("quality_backfill",)])


@unittest.skipUnless(TEST_DATABASE_URL and DBT_BIN, "TEST_DATABASE_URL or dbt is not available")
class RetriedDecisionPostgresTest(unittest.TestCase):
    """A retried task never decides or emails twice, and a backfill of bytes a
    reviewer already answered reuses that answer."""

    @classmethod
    def setUpClass(cls):
        import psycopg
        from psycopg.conninfo import conninfo_to_dict

        from migrate import apply_migrations

        cls.conn = psycopg.connect(TEST_DATABASE_URL, autocommit=True)
        apply_migrations(cls.conn, cls.conn.execute("SELECT current_database()").fetchone()[0])
        cls.conn.execute(
            "TRUNCATE bronze.authorization_records, audit.batch_publications, "
            "audit.batch_quality_results, audit.arrival_checks, audit.batch_reviews, "
            "audit.batch_reconciliation, audit.batch_loads"
        )
        cls.landing = TemporaryDirectory()
        cls.landing_dir = Path(cls.landing.name)
        info = conninfo_to_dict(TEST_DATABASE_URL)
        cls.env = dbt_environment(
            host=info.get("host", "127.0.0.1"), port=int(info.get("port", 5432)),
            dbname=info["dbname"], user=info.get("user", ""), password=info.get("password"),
        )
        # Four normal Mondays, then a low-volume Monday held for review.
        for day in (5, 12, 19, 26):
            batch = generate_batch(date(2026, 1, day))
            land(cls.landing_dir, batch)
            cls.load(batch["batch_id"], f"run-{day}")
        cls.batch = generate_batch(date(2026, 2, 2), scenario="low_volume")
        land(cls.landing_dir, cls.batch)

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        cls.landing.cleanup()

    @classmethod
    def load(cls, batch_id, run):
        from bronze import run_bronze_load

        return run_bronze_load(
            cls.conn, cls.landing_dir, batch_id, dag_id="test", dag_run_id=run,
        ).load_id

    def build_and_decide(self, run, **options):
        from quality import build_silver, record_quality_result

        load_id = self.load(self.batch["batch_id"], run)
        build_silver(self.conn, self.env, dbt_bin=DBT_BIN)
        return load_id, lambda: record_quality_result(
            self.conn, self.batch["batch_id"], load_id, dag_id="test", dag_run_id=run, **options,
        )

    def count(self, table, run):
        return self.conn.execute(
            f"SELECT count(*) FROM audit.{table} WHERE dag_run_id = %s", (run,)
        ).fetchone()[0]

    def test_retries_reuse_the_decision_and_backfill_reuses_the_review(self):
        from quality import record_review_decision

        # The first run holds the day; a retried attempt finds that decision.
        load_id, decide = self.build_and_decide("first")
        first = decide()
        self.assertEqual((first.outcome, first.already_recorded), ("pending_review", False))
        again = decide()
        self.assertEqual((again.outcome, again.already_recorded), ("pending_review", True))
        self.assertEqual(self.count("batch_quality_results", "first"), 1)

        # The reviewer approves; a retried attempt finds the answer, not a refusal.
        def review():
            return record_review_decision(
                self.conn, self.batch["batch_id"], load_id, approved=True, reviewer="admin",
                dag_id="test", dag_run_id="first",
            )
        approved = review()
        self.assertEqual((approved.outcome, approved.already_recorded), ("accepted", False))
        retried = review()
        self.assertEqual((retried.outcome, retried.already_recorded), ("accepted", True))
        self.assertEqual(self.count("batch_reviews", "first"), 1)
        self.assertEqual(self.count("batch_quality_results", "first"), 2)
        # A retry of the decision after the answer keeps the reviewer's decision.
        self.assertEqual(decide().outcome, "accepted")
        self.assertEqual(self.count("batch_quality_results", "first"), 2)

        # A backfill of the same bytes reuses the approval instead of asking again.
        _, decide_backfill = self.build_and_decide("backfill", backfill=True)
        carried = decide_backfill()
        review_id = self.conn.execute("SELECT max(review_id) FROM audit.batch_reviews").fetchone()[0]
        self.assertEqual((carried.outcome, carried.carried_review_id), ("accepted", review_id))

        # A regular run (not a backfill) still asks a person.
        _, decide_regular = self.build_and_decide("regular")
        self.assertEqual(decide_regular().outcome, "pending_review")


if __name__ == "__main__":
    unittest.main()
