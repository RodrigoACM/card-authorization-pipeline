"""Gold publication, reporting views, and the versioned decline-rate rule.

The unit tests always run. The PostgreSQL tests run only when
TEST_DATABASE_URL points at a disposable database and dbt is installed
(AUTH_DBT_BIN or dbt on the PATH), as in CI. They rebuild the bronze, audit,
silver, reference, and gold schemas there, so never point it at a database
you keep.
"""

from datetime import date, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from generator import generate_batch
from publication import PublicationOutcome, decline_alert_notification
from quality import find_dbt

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
DBT_BIN = find_dbt()
REFERENCE_DATE = date(2027, 2, 10)


def days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


class DeclineAlertEmailTest(unittest.TestCase):
    def outcome(self, **changes):
        values = dict(
            batch_id="authorizations-2027-02-10", reference_date=date(2027, 2, 10), load_id=42,
            total_volume=630_000, approved_count=218_000, declined_count=405_000,
            decline_rate=0.650113, decline_rate_threshold=0.60,
            decline_rule_version="decline_rate_v2", is_decline_alert=True,
        )
        return PublicationOutcome(**(values | changes))

    def test_alert_email_states_rate_threshold_and_rule_version(self):
        notification = decline_alert_notification(self.outcome())
        body = notification.body()
        self.assertEqual(notification.kind, "anomaly_published")
        self.assertIn("Operational anomaly published", notification.subject)
        self.assertIn("Status: published_with_alert", body)
        self.assertIn("Decline rate: 65.0%", body)
        self.assertIn("Threshold: 60%", body)
        self.assertIn("Rule version: decline_rate_v2", body)
        self.assertIn("Possible authorization issue", body)

    def test_no_alert_within_the_threshold(self):
        with self.assertRaises(ValueError):
            decline_alert_notification(self.outcome(is_decline_alert=False))


@unittest.skipUnless(TEST_DATABASE_URL and DBT_BIN, "TEST_DATABASE_URL or dbt is not available")
class GoldPostgresTest(unittest.TestCase):
    """February 2026 and February 2027, with a 65% decline spike in each period."""

    @classmethod
    def setUpClass(cls):
        import psycopg
        from psycopg.conninfo import conninfo_to_dict

        from bronze import run_bronze_load
        from migrate import apply_migrations
        from publication import publish_gold
        from quality import build_silver, dbt_environment, record_quality_result

        cls.conn = psycopg.connect(TEST_DATABASE_URL, autocommit=True)
        database = cls.conn.execute("SELECT current_database()").fetchone()[0]
        apply_migrations(cls.conn, database)
        cls.conn.execute(
            "TRUNCATE bronze.authorization_records, audit.batch_publications, "
            "audit.batch_quality_results, audit.arrival_checks, audit.batch_reviews, "
            "audit.batch_loads"
        )
        cls.landing = TemporaryDirectory()
        cls.landing_dir = Path(cls.landing.name)

        scenarios = {
            date(2026, 5, 9): "high_declines",   # 65% under the 70% rule: no alert.
            date(2027, 1, 31): "high_declines",  # Last day of the 70% rule: no alert.
            date(2027, 2, 9): "zero_amount",     # Rejected: never published.
            REFERENCE_DATE: "high_declines",     # 65% under the 60% rule: alert.
        }
        cls.undecided = date(2027, 2, 3)         # Loaded, but no quality decision yet.
        cls.missing_hour = 3                     # Removed from the reference date.
        cls.batches = {}
        all_days = (
            days(date(2026, 2, 1), date(2026, 2, 10)) + [date(2026, 5, 9), date(2027, 1, 31)]
            + days(date(2027, 2, 1), REFERENCE_DATE)
        )
        for day in all_days:
            batch = generate_batch(day, scenario=scenarios.get(day, "normal"))
            if day == REFERENCE_DATE:
                records = [r for r in batch["records"] if r["hour"] != cls.missing_hour]
                batch |= {
                    "records": records,
                    "row_count": len(records),
                    "authorization_count": sum(r["authorization_count"] for r in records),
                }
            cls.batches[day] = batch
        cls.loads = {}
        for day, batch in cls.batches.items():
            cls.land(batch)
            cls.loads[day] = run_bronze_load(
                cls.conn, cls.landing_dir, batch["batch_id"], dag_id="test", dag_run_id=f"run-{day}",
            ).load_id

        info = conninfo_to_dict(TEST_DATABASE_URL)
        cls.env = dbt_environment(
            host=info.get("host", "127.0.0.1"), port=int(info.get("port", 5432)),
            dbname=info["dbname"], user=info.get("user", ""), password=info.get("password"),
        )
        cls.silver_output = build_silver(cls.conn, cls.env, dbt_bin=DBT_BIN)
        cls.outcomes = {
            day: record_quality_result(
                cls.conn, batch["batch_id"], cls.loads[day], dag_id="test", dag_run_id=f"run-{day}",
            )
            for day, batch in cls.batches.items()
            if day != cls.undecided
        }
        cls.gold_output = publish_gold(cls.conn, cls.env, dbt_bin=DBT_BIN)

    @classmethod
    def land(cls, batch):
        path = cls.landing_dir / f"{batch['batch_id']}.json"
        path.write_text(json.dumps(batch), encoding="utf-8")

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        cls.landing.cleanup()

    def query(self, sql, params=()):
        return self.conn.execute(sql, params).fetchall()

    def daily(self, day):
        return self.conn.execute(
            """
            SELECT decline_rate, decline_rate_threshold, decline_rule_version, is_decline_alert
            FROM gold.fct_daily_authorizations WHERE reference_date = %s
            """,
            (day,),
        ).fetchone()

    def test_silver_build_leaves_gold_to_publication(self):
        self.assertIn("ERROR=0", self.silver_output)
        self.assertNotIn("fct_authorizations", self.silver_output)
        self.assertIn("ERROR=0", self.gold_output)
        self.assertIn("fct_daily_authorizations", self.gold_output)

    def test_only_accepted_loads_are_published(self):
        self.assertEqual(self.outcomes[date(2027, 2, 9)].outcome, "rejected")
        published = {row[0] for row in self.query("SELECT reference_date FROM gold.fct_daily_authorizations")}
        expected = set(self.batches) - {date(2027, 2, 9), self.undecided}
        self.assertEqual(published, expected)
        self.assertTrue(all(self.outcomes[day].accepted for day in expected))

    def test_threshold_follows_the_reference_date(self):
        spring, last_january, reference = (
            self.daily(date(2026, 5, 9)), self.daily(date(2027, 1, 31)), self.daily(REFERENCE_DATE)
        )
        for row in (spring, last_january, reference):
            self.assertAlmostEqual(float(row[0]), 0.65, delta=0.02)
        self.assertEqual(spring[1:], (Decimal("0.70"), "decline_rate_v1", False))
        self.assertEqual(last_january[1:], (Decimal("0.70"), "decline_rate_v1", False))
        self.assertEqual(reference[1:], (Decimal("0.60"), "decline_rate_v2", True))
        normal_february = self.daily(date(2027, 2, 1))
        self.assertEqual(normal_february[1:], (Decimal("0.60"), "decline_rate_v2", False))
        alerts = self.query("SELECT reference_date FROM gold.fct_daily_authorizations WHERE is_decline_alert")
        self.assertEqual(alerts, [(REFERENCE_DATE,)])

    def test_report_title_flags_the_february_spike(self):
        reference_date, title, eight_day_start, month_start = self.conn.execute(
            "SELECT reference_date, report_title, eight_day_start, month_to_date_start "
            "FROM gold.rpt_report_context"
        ).fetchone()
        self.assertEqual(reference_date, REFERENCE_DATE)
        self.assertEqual(title, "Daily authorizations 2027-02-10 · Possible authorization issue")
        self.assertEqual((eight_day_start, month_start), (date(2027, 2, 3), date(2027, 2, 1)))

    def test_daily_totals_and_weighted_ticket_match_the_batch(self):
        batch = self.batches[date(2027, 2, 2)]
        approved = [r for r in batch["records"] if r["status"] == "approved"]
        authorized = sum(r["requested_amount_cents"] for r in approved)
        approved_count = sum(r["authorization_count"] for r in approved)
        total, ticket = self.conn.execute(
            "SELECT total_count, average_ticket_brl FROM gold.fct_daily_authorizations "
            "WHERE reference_date = '2027-02-02'"
        ).fetchone()
        self.assertEqual(total, batch["authorization_count"])
        self.assertAlmostEqual(float(ticket), authorized / approved_count / 100, places=2)

    def test_eight_days_show_unpublished_days_as_missing(self):
        rows = self.query(
            """
            SELECT calendar_date, bool_and(is_published), sum(total_count), count(*)
            FROM gold.rpt_eight_days GROUP BY calendar_date ORDER BY calendar_date
            """
        )
        self.assertEqual([row[0] for row in rows], days(date(2027, 2, 3), REFERENCE_DATE))
        self.assertTrue(all(row[3] == 8 for row in rows))  # 2 brands x 4 variants.
        by_day = {row[0]: row for row in rows}
        for missing in (self.undecided, date(2027, 2, 9)):
            self.assertEqual(by_day[missing][1:3], (False, None))
        self.assertEqual(
            by_day[date(2027, 2, 4)][2], self.batches[date(2027, 2, 4)]["authorization_count"]
        )

    def test_month_to_date_compares_the_same_days_a_year_earlier(self):
        rows = dict(self.query(
            """
            SELECT period, sum(total_count) FROM gold.rpt_month_to_date
            GROUP BY period
            """
        ))
        previous = sum(self.batches[day]["authorization_count"] for day in days(date(2026, 2, 1), date(2026, 2, 10)))
        current = sum(
            self.batches[day]["authorization_count"]
            for day in days(date(2027, 2, 1), REFERENCE_DATE)
            if day not in (self.undecided, date(2027, 2, 9))
        )
        self.assertEqual(rows, {"previous_year": previous, "current": current})
        labels = self.query("SELECT DISTINCT period, period_label FROM gold.rpt_month_to_date ORDER BY 1")
        self.assertEqual(labels, [("current", "February 2027"), ("previous_year", "February 2026")])

    def test_hourly_curve_has_72_hours_and_missing_hours_are_not_zero(self):
        rows = self.query(
            """
            SELECT hour_start, bool_and(is_missing_hour), sum(total_count)
            FROM gold.rpt_hourly_72h GROUP BY hour_start ORDER BY hour_start
            """
        )
        self.assertEqual(len(rows), 72)
        self.assertEqual(rows[0][0].date(), date(2027, 2, 8))
        missing = [row[0] for row in rows if row[1]]
        # The rejected day is missing as a whole, and one hour of the reference date.
        self.assertEqual(len(missing), 25)
        self.assertTrue(all(row[2] is None for row in rows if row[1]))
        self.assertIn(
            (REFERENCE_DATE.isoformat(), self.missing_hour),
            {(m.date().isoformat(), m.hour) for m in missing},
        )
        self.assertTrue(all(row[2] > 0 for row in rows if not row[1]))

    def test_day_ranking_covers_the_reference_year(self):
        rows = self.query(
            "SELECT reference_date, total_count, volume_rank, is_reference_date "
            "FROM gold.rpt_day_ranking ORDER BY volume_rank, reference_date"
        )
        self.assertTrue(all(row[0].year == 2027 for row in rows))
        self.assertEqual(len(rows), 9)  # 2027-01-31 and eight published February days.
        self.assertEqual(rows[0][1], max(row[1] for row in rows))
        self.assertEqual([row[0] for row in rows if row[3]], [REFERENCE_DATE])

    def test_publication_is_audited_and_the_alert_is_emailed_once(self):
        from publication import NotPublished, read_publication, record_publication

        outcome = read_publication(
            self.conn, self.batches[REFERENCE_DATE]["batch_id"], self.loads[REFERENCE_DATE]
        )
        self.assertTrue(outcome.is_decline_alert)
        self.assertIn("Rule version: decline_rate_v2", decline_alert_notification(outcome).body())
        record_publication(
            self.conn, outcome, alert_status="sent", dag_id="test", dag_run_id="publish",
        )
        row = self.conn.execute(
            "SELECT decline_rule_version, decline_rate_threshold, is_decline_alert, alert_status "
            "FROM audit.batch_publications WHERE batch_id = %s",
            (outcome.batch_id,),
        ).fetchone()
        self.assertEqual(row, ("decline_rate_v2", Decimal("0.60"), True, "sent"))
        import psycopg

        with self.assertRaises(psycopg.errors.CheckViolation):  # An alert must be emailed.
            record_publication(
                self.conn, outcome, alert_status="not_needed", dag_id="test", dag_run_id="bad",
            )
        with self.assertRaises(NotPublished):
            read_publication(
                self.conn, self.batches[date(2027, 2, 9)]["batch_id"], self.loads[date(2027, 2, 9)]
            )

    def test_reprocessing_an_old_day_keeps_the_rule_of_its_date(self):
        """Reloads 2026-05-09 with the same content; the other days are unchanged."""
        from bronze import run_bronze_load
        from publication import publish_gold, read_publication
        from quality import StaleLoad, build_silver, record_quality_result

        day = date(2026, 5, 9)
        batch = self.batches[day]
        new_load = run_bronze_load(
            self.conn, self.landing_dir, batch["batch_id"], dag_id="test", dag_run_id="reprocess",
        ).load_id
        build_silver(self.conn, self.env, dbt_bin=DBT_BIN)
        record_quality_result(self.conn, batch["batch_id"], new_load, dag_id="test", dag_run_id="reprocess")
        publish_gold(self.conn, self.env, dbt_bin=DBT_BIN)
        outcome = read_publication(self.conn, batch["batch_id"], new_load)
        self.assertEqual(
            (outcome.decline_rate_threshold, outcome.decline_rule_version, outcome.is_decline_alert),
            (0.70, "decline_rate_v1", False),
        )
        with self.assertRaises(StaleLoad):
            read_publication(self.conn, batch["batch_id"], self.loads[day])


if __name__ == "__main__":
    unittest.main()
