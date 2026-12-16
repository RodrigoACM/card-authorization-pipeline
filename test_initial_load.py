"""Initial history load. The plan checks always run; the Bronze checks run only
when TEST_DATABASE_URL points at a disposable database, as in CI."""

from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from generator import generate_batch
from initial_load import load, loaded_hashes, plan

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


def write_batch(directory: Path, day: date) -> Path:
    batch = generate_batch(day)
    path = directory / f"{batch['batch_id']}.json"
    path.write_bytes((json.dumps(batch, indent=2) + "\n").encode("utf-8"))
    return path


class PlanTest(unittest.TestCase):
    def test_skips_only_days_with_the_same_content_in_bronze(self):
        with TemporaryDirectory() as source:
            first = write_batch(Path(source), date(2026, 1, 1))
            second = write_batch(Path(source), date(2026, 1, 2))
            loaded = {
                first.stem: sha256(first.read_bytes()).hexdigest(),
                second.stem: "0" * 64,
            }
            to_load, skipped = plan([first, second], loaded)
        self.assertEqual(skipped, [first])
        self.assertEqual([path for path, _ in to_load], [second])


@unittest.skipUnless(TEST_DATABASE_URL, "TEST_DATABASE_URL is not set")
class InitialLoadPostgresTest(unittest.TestCase):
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
            "TRUNCATE bronze.authorization_records, audit.batch_publications, "
            "audit.batch_quality_results, audit.arrival_checks, audit.batch_reviews, "
            "audit.batch_reconciliation, audit.batch_loads"
        )
        self.source = Path(self.enterContext(TemporaryDirectory()))
        self.landing = Path(self.enterContext(TemporaryDirectory()))
        self.files = [write_batch(self.source, date(2026, 1, day)) for day in (1, 2)]

    def test_lands_the_same_bytes_loads_bronze_and_reruns_without_duplicates(self):
        to_load, skipped = plan(self.files, loaded_hashes(self.conn))
        self.assertEqual((len(to_load), skipped), (2, []))
        self.assertEqual(load(self.conn, to_load, self.landing, revision="test", log=lambda _: None), 2)

        for path in self.files:
            self.assertEqual((self.landing / path.name).read_bytes(), path.read_bytes())
        loads = self.conn.execute(
            "SELECT dag_id, status, count(*) FROM audit.batch_loads GROUP BY 1, 2"
        ).fetchall()
        self.assertEqual(loads, [("initial_load", "loaded", 2)])

        to_load, skipped = plan(self.files, loaded_hashes(self.conn))
        self.assertEqual((to_load, skipped), ([], self.files))


if __name__ == "__main__":
    unittest.main()
