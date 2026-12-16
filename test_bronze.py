"""Bronze loader tests.

The file checks always run. The PostgreSQL tests run only when
TEST_DATABASE_URL points at a disposable database, as in CI. They create the
bronze and audit schemas there, so never point it at a database you keep.
"""

from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from bronze import BatchIntegrityError, read_landed_batch, run_bronze_load
from generator import generate_batch
from landing import write_once

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


def land(landing_dir: Path, batch: dict) -> str:
    content = (json.dumps(batch, indent=2) + "\n").encode("utf-8")
    write_once(landing_dir / f"{batch['batch_id']}.json", content)
    return sha256(content).hexdigest()


class ReadLandedBatchTest(unittest.TestCase):
    def setUp(self):
        self.landing_dir = Path(self.enterContext(TemporaryDirectory()))
        self.batch = generate_batch(date(2026, 1, 2))
        self.batch_id = self.batch["batch_id"]
        self.digest = land(self.landing_dir, self.batch)

    def test_reads_landed_file_and_matches_announced_hash(self):
        landed = read_landed_batch(self.landing_dir, self.batch_id, self.digest)
        self.assertEqual(landed.content_sha256, self.digest)
        self.assertEqual(landed.reference_date, date(2026, 1, 2))
        self.assertEqual(len(landed.batch.records), self.batch["row_count"])

    def test_rejects_hash_that_differs_from_trigger(self):
        with self.assertRaisesRegex(BatchIntegrityError, "trigger announced"):
            read_landed_batch(self.landing_dir, self.batch_id, "0" * 64)

    def test_rejects_missing_file_and_unsafe_batch_id(self):
        with self.assertRaisesRegex(BatchIntegrityError, "not in the landing"):
            read_landed_batch(self.landing_dir, "authorizations-2026-01-03")
        with self.assertRaisesRegex(BatchIntegrityError, "Invalid batch ID"):
            read_landed_batch(self.landing_dir, "../authorizations-2026-01-02")

    def test_rejects_file_whose_manifest_does_not_reconcile(self):
        tampered = self.batch | {
            "batch_id": "authorizations-2026-01-09",
            "reference_date": "2026-01-09",
            "authorization_count": self.batch["authorization_count"] + 1,
        }
        (self.landing_dir / "authorizations-2026-01-09.json").write_text(json.dumps(tampered))
        with self.assertRaisesRegex(BatchIntegrityError, "violates the batch contract"):
            read_landed_batch(self.landing_dir, "authorizations-2026-01-09")


@unittest.skipUnless(TEST_DATABASE_URL, "TEST_DATABASE_URL is not set")
class BronzeLoadPostgresTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import psycopg
        from migrate import apply_migrations

        cls.conn = psycopg.connect(TEST_DATABASE_URL, autocommit=True)
        database = cls.conn.execute("SELECT current_database()").fetchone()[0]
        apply_migrations(cls.conn, database)

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()

    def setUp(self):
        self.conn.execute(
            "TRUNCATE bronze.authorization_records, audit.batch_publications, audit.batch_quality_results, "
            "audit.arrival_checks, audit.batch_reviews, audit.batch_reconciliation, audit.batch_loads"
        )
        self.landing_dir = Path(self.enterContext(TemporaryDirectory()))
        self.batch = generate_batch(date(2026, 1, 2))
        self.batch_id = self.batch["batch_id"]
        self.digest = land(self.landing_dir, self.batch)

    def load(self, run_id, expected=None):
        return run_bronze_load(
            self.conn, self.landing_dir, self.batch_id,
            dag_id="authorization_batch_bronze", dag_run_id=run_id,
            expected_sha256=expected, revision="test-revision",
        )

    def bronze_totals(self):
        return self.conn.execute(
            """
            SELECT count(*), sum(authorization_count), count(DISTINCT load_id)
            FROM bronze.authorization_records WHERE batch_id = %s
            """,
            (self.batch_id,),
        ).fetchone()

    def test_loads_batch_and_reconciles_with_manifest(self):
        result = self.load("run-1", self.digest)

        self.assertEqual(self.bronze_totals(), (
            self.batch["row_count"], self.batch["authorization_count"], 1,
        ))
        audit = self.conn.execute(
            """
            SELECT status, content_sha256, loaded_row_count, loaded_authorization_count,
                   code_revision, finished_at IS NOT NULL
            FROM audit.batch_loads WHERE load_id = %s
            """,
            (result.load_id,),
        ).fetchone()
        self.assertEqual(audit, (
            "loaded", self.digest, self.batch["row_count"],
            self.batch["authorization_count"], "test-revision", True,
        ))
        amount = sum(row["requested_amount_cents"] for row in self.batch["records"])
        self.assertEqual(result.requested_amount_cents, amount)
        variants = self.conn.execute(
            """
            SELECT count(DISTINCT card_variant), min(format_version), max(max_requested_amount_cents)
            FROM bronze.authorization_records WHERE batch_id = %s
            """,
            (self.batch_id,),
        ).fetchone()
        self.assertEqual(variants[:2], (4, 2))
        self.assertEqual(variants[2], max(r["max_requested_amount_cents"] for r in self.batch["records"]))

    def test_reprocessing_replaces_rows_without_duplicates(self):
        first = self.load("run-1", self.digest)
        second = self.load("manual-reload")

        rows, authorizations, loads = self.bronze_totals()
        self.assertEqual((rows, authorizations), (
            self.batch["row_count"], self.batch["authorization_count"],
        ))
        self.assertEqual(loads, 1)
        load_ids = self.conn.execute(
            "SELECT DISTINCT load_id FROM bronze.authorization_records"
        ).fetchall()
        self.assertEqual(load_ids, [(second.load_id,)])
        statuses = self.conn.execute(
            "SELECT load_id, status FROM audit.batch_loads ORDER BY load_id"
        ).fetchall()
        self.assertEqual(statuses, [(first.load_id, "loaded"), (second.load_id, "loaded")])

    def test_failed_load_is_audited_and_keeps_previous_rows(self):
        self.load("run-1", self.digest)

        with self.assertRaises(BatchIntegrityError):
            self.load("run-2", "0" * 64)

        self.assertEqual(self.bronze_totals()[0], self.batch["row_count"])
        status, error, finished = self.conn.execute(
            """
            SELECT status, error_message, finished_at IS NOT NULL
            FROM audit.batch_loads WHERE dag_run_id = 'run-2'
            """
        ).fetchone()
        self.assertEqual((status, finished), ("failed", True))
        self.assertIn("trigger announced", error)

    def test_zero_amount_batch_lands_in_bronze_for_downstream_checks(self):
        batch = generate_batch(date(2026, 1, 4), scenario="zero_amount")
        land(self.landing_dir, batch)
        result = run_bronze_load(
            self.conn, self.landing_dir, batch["batch_id"],
            dag_id="authorization_batch_bronze", dag_run_id="run-zero",
        )
        self.assertEqual(result.row_count, batch["row_count"])


if __name__ == "__main__":
    unittest.main()
